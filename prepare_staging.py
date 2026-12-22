from __future__ import annotations

import argparse
import csv
import gzip
import shutil
import sqlite3
import sys
import time
from pathlib import Path

DEFAULT_ROOT = Path(r"D:\Big Data Datasets")

AIS_OUTPUT_COLUMNS = [
    "object_id",
    "mmsi",
    "vessel_name",
    "imo",
    "call_sign",
    "vessel_type",
    "vessel_type_name",
    "navigation_status",
    "vessel_length",
    "width",
    "draft",
    "cargo",
    "transceiver",
    "duration_minutes",
    "start_time",
    "end_time",
    "min_lon",
    "max_lon",
    "min_lat",
    "max_lat",
    "centroid_lon",
    "centroid_lat",
    "year_month",
]


def format_size(num_bytes: int) -> str:
    """Format bytes as a human-readable string."""
    mb = num_bytes / (1024 * 1024)
    if mb >= 1024:
        return f"{mb / 1024:.2f} GB"
    return f"{mb:.2f} MB"


def stage_maritime_ais(
    extracted_dir: Path,
    staging_dir: Path,
    force: bool = False,
    max_rows: int | None = None,
) -> None:
    """Convert MarineCadastre .gpkg files into gzipped CSVs with bbox & centroid."""
    src_root = extracted_dir / "maritime_ais"
    dst_root = staging_dir / "maritime_ais"
    dst_root.mkdir(parents=True, exist_ok=True)

    gpkg_files = sorted(src_root.rglob("*.gpkg"))
    if not gpkg_files:
        print(f"  [warn] No .gpkg files found under {src_root}")
        return

    for gpkg_path in gpkg_files:
        year_month = gpkg_path.parent.name
        out_path = dst_root / f"{gpkg_path.stem}.csv.gz"
        marker = dst_root / f".staged_{gpkg_path.stem}.ok"

        if marker.exists() and out_path.exists() and not force:
            print(f"  [skip] Already staged: {out_path.name} ({format_size(out_path.stat().st_size)})")
            continue

        tmp_path = out_path.with_suffix(out_path.suffix + ".part")
        t0 = time.monotonic()
        print(f"  [maritime] Converting {gpkg_path.name} ({format_size(gpkg_path.stat().st_size)}) -> {out_path.name}")

        con = sqlite3.connect(f"file:{gpkg_path}?mode=ro", uri=True)
        try:
            cur = con.cursor()
            contents = cur.execute(
                "SELECT table_name FROM gpkg_contents WHERE data_type = 'features' LIMIT 1"
            ).fetchone()
            if not contents:
                raise RuntimeError(f"No feature table found in {gpkg_path}")
            table_name = contents[0]

            rtree_table = f"rtree_{table_name}_Shape"
            has_rtree = (
                cur.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                    (rtree_table,),
                ).fetchone()
                is not None
            )

            if has_rtree:
                query = f"""
                    SELECT
                        t.OBJECTID,
                        t.mmsi,
                        t.vessel_name,
                        t.imo,
                        t.call_sign,
                        t.vessel_type,
                        t.vessel_type_name,
                        t.navigation_status,
                        t.vessel_length,
                        t.width,
                        t.draft,
                        t.cargo,
                        t.transceiver,
                        t.duration_minutes,
                        t.start_time,
                        t.end_time,
                        r.minx,
                        r.maxx,
                        r.miny,
                        r.maxy
                    FROM "{table_name}" t
                    LEFT JOIN "{rtree_table}" r ON r.id = t.OBJECTID
                """
            else:
                query = f"""
                    SELECT
                        OBJECTID, mmsi, vessel_name, imo, call_sign,
                        vessel_type, vessel_type_name, navigation_status,
                        vessel_length, width, draft, cargo, transceiver,
                        duration_minutes, start_time, end_time,
                        NULL, NULL, NULL, NULL
                    FROM "{table_name}"
                """

            if max_rows is not None:
                query += f" LIMIT {int(max_rows)}"

            row_count = 0
            with gzip.open(tmp_path, "wt", encoding="utf-8", newline="", compresslevel=5) as gz_out:
                writer = csv.writer(gz_out)
                writer.writerow(AIS_OUTPUT_COLUMNS)

                cur.execute(query)
                while True:
                    batch = cur.fetchmany(50_000)
                    if not batch:
                        break
                    out_rows = []
                    for row in batch:
                        min_lon, max_lon, min_lat, max_lat = row[16], row[17], row[18], row[19]
                        if min_lon is not None and max_lon is not None:
                            centroid_lon = round((min_lon + max_lon) / 2.0, 6)
                        else:
                            centroid_lon = ""
                        if min_lat is not None and max_lat is not None:
                            centroid_lat = round((min_lat + max_lat) / 2.0, 6)
                        else:
                            centroid_lat = ""
                        start_ts = row[14]
                        row_ym = (
                            start_ts[:7]
                            if isinstance(start_ts, str) and len(start_ts) >= 7
                            else year_month
                        )
                        out_rows.append((*row, centroid_lon, centroid_lat, row_ym))
                    writer.writerows(out_rows)
                    row_count += len(out_rows)
                    elapsed = max(time.monotonic() - t0, 0.001)
                    print(
                        f"\r    -> {row_count:,} rows ({row_count / elapsed:,.0f} rows/s)",
                        end="",
                        flush=True,
                    )
            print()
        finally:
            con.close()

        tmp_path.replace(out_path)
        marker.write_text(f"rows={row_count}\n", encoding="utf-8")
        elapsed = time.monotonic() - t0
        print(
            f"  [done] {out_path.name}: {row_count:,} rows, "
            f"{format_size(out_path.stat().st_size)} in {elapsed:.1f}s"
        )


def stage_weather_noaa(
    extracted_dir: Path,
    staging_dir: Path,
    force: bool = False,
    max_files_per_year: int | None = None,
) -> None:
    """Compact thousands of per-station NOAA GSOD CSVs into one .csv.gz per year."""
    src_root = extracted_dir / "weather_noaa_gsod"
    dst_root = staging_dir / "weather_noaa_gsod"
    dst_root.mkdir(parents=True, exist_ok=True)

    year_dirs = sorted(p for p in src_root.iterdir() if p.is_dir())
    if not year_dirs:
        print(f"  [warn] No year directories found under {src_root}")
        return

    for year_dir in year_dirs:
        year = year_dir.name
        out_path = dst_root / f"noaa_gsod_{year}.csv.gz"
        marker = dst_root / f".staged_{year}.ok"

        if marker.exists() and out_path.exists() and not force:
            print(f"  [skip] Already staged: {out_path.name} ({format_size(out_path.stat().st_size)})")
            continue

        csv_files = sorted(year_dir.glob("*.csv"))
        if max_files_per_year is not None:
            csv_files = csv_files[:max_files_per_year]
        if not csv_files:
            print(f"  [warn] No CSV files in {year_dir}")
            continue

        tmp_path = out_path.with_suffix(out_path.suffix + ".part")
        t0 = time.monotonic()
        print(f"  [weather] Compacting {len(csv_files):,} station CSVs for {year} -> {out_path.name}")

        total_rows = 0
        header_written = False
        expected_header: str | None = None

        with gzip.open(tmp_path, "wt", encoding="utf-8", newline="", compresslevel=5) as gz_out:
            for idx, csv_path in enumerate(csv_files, start=1):
                with open(csv_path, "r", encoding="utf-8", errors="replace") as fin:
                    header = fin.readline()
                    if not header:
                        continue
                    if not header_written:
                        gz_out.write(header)
                        expected_header = header.strip()
                        header_written = True
                    elif header.strip() != expected_header:
                        # Skip malformed files with unexpected headers
                        continue

                    for line in fin:
                        if line.strip():
                            gz_out.write(line)
                            total_rows += 1

                if idx % 1000 == 0 or idx == len(csv_files):
                    print(
                        f"\r    -> {idx:,}/{len(csv_files):,} stations | {total_rows:,} daily rows",
                        end="",
                        flush=True,
                    )
        print()

        tmp_path.replace(out_path)
        marker.write_text(f"files={len(csv_files)},rows={total_rows}\n", encoding="utf-8")
        elapsed = time.monotonic() - t0
        print(
            f"  [done] {out_path.name}: {total_rows:,} rows, "
            f"{format_size(out_path.stat().st_size)} in {elapsed:.1f}s"
        )


def stage_agriculture_faostat(
    extracted_dir: Path,
    staging_dir: Path,
    force: bool = False,
) -> None:
    """Normalize FAOSTAT CSVs to UTF-8 and compress the main normalized table."""
    src_root = extracted_dir / "agriculture_faostat"
    dst_root = staging_dir / "agriculture_faostat"
    dst_root.mkdir(parents=True, exist_ok=True)

    main_csv = src_root / "Production_Crops_Livestock_E_All_Data_(Normalized).csv"
    if not main_csv.exists():
        print(f"  [warn] Main FAOSTAT CSV not found: {main_csv}")
        return

    out_main = dst_root / "faostat_crops_livestock.csv.gz"
    marker = dst_root / ".staged_faostat.ok"

    if marker.exists() and out_main.exists() and not force:
        print(f"  [skip] Already staged: {out_main.name} ({format_size(out_main.stat().st_size)})")
        return

    t0 = time.monotonic()
    print(f"  [agriculture] UTF-8 normalizing & compressing {main_csv.name} ({format_size(main_csv.stat().st_size)})")
    tmp_path = out_main.with_suffix(out_main.suffix + ".part")
    row_count = 0

    with (
        open(main_csv, "r", encoding="latin1", newline="") as fin,
        gzip.open(tmp_path, "wt", encoding="utf-8", newline="", compresslevel=5) as gz_out,
    ):
        for line in fin:
            gz_out.write(line)
            row_count += 1

    tmp_path.replace(out_main)

    # Copy lookup CSVs with UTF-8 normalization
    for lookup in sorted(src_root.glob("*.csv")):
        if lookup.name == main_csv.name:
            continue
        dst_lookup = dst_root / lookup.name
        with (
            open(lookup, "r", encoding="latin1", newline="") as fin,
            open(dst_lookup, "w", encoding="utf-8", newline="") as fout,
        ):
            shutil.copyfileobj(fin, fout)

    marker.write_text(f"lines={row_count}\n", encoding="utf-8")
    elapsed = time.monotonic() - t0
    print(
        f"  [done] {out_main.name}: {row_count - 1:,} rows, "
        f"{format_size(out_main.stat().st_size)} in {elapsed:.1f}s"
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Prepare staged, HDFS-ready files from extracted datasets."
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_ROOT,
        help=f"Dataset root containing extracted/ and staging/ (default: {DEFAULT_ROOT})",
    )
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=["all", "weather", "agriculture", "maritime"],
        default=["all"],
        help="Datasets to stage (default: all)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-stage even if .ok marker already exists.",
    )
    parser.add_argument(
        "--sample-rows",
        type=int,
        default=None,
        help="Optional row limit per AIS .gpkg file (for quick smoke testing).",
    )
    parser.add_argument(
        "--sample-stations",
        type=int,
        default=None,
        help="Optional station file limit per NOAA year (for quick smoke testing).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    selected = set(args.datasets)
    if "all" in selected:
        selected = {"weather", "agriculture", "maritime"}

    extracted_dir = args.root / "extracted"
    staging_dir = args.root / "staging"
    staging_dir.mkdir(parents=True, exist_ok=True)

    print(f"Extracted source : {extracted_dir}")
    print(f"Staging output   : {staging_dir}")

    if "agriculture" in selected:
        print("\n=== Staging Agriculture (FAOSTAT) ===")
        stage_agriculture_faostat(extracted_dir, staging_dir, force=args.force)

    if "weather" in selected:
        print("\n=== Staging Weather & Hydrique (NOAA GSOD) ===")
        stage_weather_noaa(
            extracted_dir,
            staging_dir,
            force=args.force,
            max_files_per_year=args.sample_stations,
        )

    if "maritime" in selected:
        print("\n=== Staging Maritime (MarineCadastre AIS) ===")
        stage_maritime_ais(
            extracted_dir,
            staging_dir,
            force=args.force,
            max_rows=args.sample_rows,
        )

    print("\nStaging complete. Ready to load into HDFS with .\\load_to_hdfs.ps1")
    return 0


if __name__ == "__main__":
    sys.exit(main())
