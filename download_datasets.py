from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DEST = Path(r"D:\Big Data Datasets")

NOAA_ARCHIVE_INDEX = "https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/"
FAOSTAT_URL = (
    "https://bulks-faostat.fao.org/production/"
    "Production_Crops_Livestock_E_All_Data_(Normalized).zip"
)
AIS_BASE_URL = "https://ocmgeodatastor1.blob.core.windows.net/marinecadastre/ais/aistrack/"
AIS_INDEX_URL = f"{AIS_BASE_URL}index-aistrack.html"

CHUNK_SIZE = 1024 * 1024  # 1 MiB
REQUEST_TIMEOUT = 60
MAX_RETRIES = 3
USER_AGENT = "NaturalResourcesBigDataDownloader/1.0"


@dataclass(frozen=True)
class DownloadTask:
    """Represents a single archive download and its extraction target."""

    dataset: str
    url: str
    archive_path: Path
    extract_dir: Path


def fetch_text(url: str) -> str:
    """Fetch HTML/text content from a URL."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as resp:
        return resp.read().decode("utf-8", errors="ignore")


def head_content_length(url: str) -> int | None:
    """Return remote Content-Length in bytes if available, else None."""
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as resp:
            cl = resp.headers.get("Content-Length")
            return int(cl) if cl and cl.isdigit() else None
    except urllib.error.URLError:
        return None


def format_size(num_bytes: int | None) -> str:
    """Format bytes as a human-readable string."""
    if num_bytes is None:
        return "unknown size"
    mb = num_bytes / (1024 * 1024)
    if mb >= 1024:
        return f"{mb / 1024:.2f} GB"
    return f"{mb:.2f} MB"


def discover_noaa_tasks(
    raw_root: Path,
    extract_root: Path,
    last_n_years: int,
    from_year: int | None = None,
    to_year: int | None = None,
) -> list[DownloadTask]:
    """Discover yearly .tar.gz archives from NOAA GSOD /archive/."""
    html = fetch_text(NOAA_ARCHIVE_INDEX)
    years = sorted(set(re.findall(r'href=["\'](\d{4})\.tar\.gz["\']', html)))
    if from_year is not None or to_year is not None:
        selected = [
            y for y in years
            if (from_year is None or int(y) >= from_year)
            and (to_year is None or int(y) <= to_year)
        ]
    else:
        selected = years[-last_n_years:] if last_n_years > 0 else years

    tasks: list[DownloadTask] = []
    for year in selected:
        filename = f"{year}.tar.gz"
        tasks.append(
            DownloadTask(
                dataset="weather",
                url=f"{NOAA_ARCHIVE_INDEX}{filename}",
                archive_path=raw_root / "weather_noaa_gsod" / filename,
                extract_dir=extract_root / "weather_noaa_gsod" / year,
            )
        )
    return tasks


def discover_faostat_tasks(raw_root: Path, extract_root: Path) -> list[DownloadTask]:
    """Build download task for FAOSTAT Crops & Livestock normalized zip."""
    filename = "Production_Crops_Livestock_E_All_Data_(Normalized).zip"
    return [
        DownloadTask(
            dataset="agriculture",
            url=FAOSTAT_URL,
            archive_path=raw_root / "agriculture_faostat" / filename,
            extract_dir=extract_root / "agriculture_faostat",
        )
    ]


def discover_ais_tasks(
    raw_root: Path, extract_root: Path, ais_years: list[str]
) -> list[DownloadTask]:
    """Discover yearly or monthly AIS Vessel Track ZIPs for the target year(s)."""
    html = fetch_text(AIS_INDEX_URL)
    tasks: list[DownloadTask] = []

    for ais_year in ais_years:
        pattern = rf'href=["\'](AISVesselTracks{re.escape(ais_year)}(?:-\d{{2}})?\.zip)["\']'
        filenames = sorted(set(re.findall(pattern, html)))
        for filename in filenames:
            period_match = re.search(r"(\d{4}(?:-\d{2})?)\.zip$", filename)
            subfolder = period_match.group(1) if period_match else filename.removesuffix(".zip")
            tasks.append(
                DownloadTask(
                    dataset="maritime",
                    url=f"{AIS_BASE_URL}{filename}",
                    archive_path=raw_root / "maritime_ais" / filename,
                    extract_dir=extract_root / "maritime_ais" / subfolder,
                )
            )
    return tasks


def cleanup_incomplete_parts(raw_root: Path) -> None:
    """Remove any leftover .part files from interrupted downloads."""
    if not raw_root.exists():
        return
    for part_file in raw_root.rglob("*.part"):
        print(f"  [cleanup] Removing incomplete download: {part_file}")
        part_file.unlink(missing_ok=True)


def download_file(url: str, dest: Path) -> None:
    """Download url to dest with .part staging, skipping completed files."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    remote_size = head_content_length(url)

    if dest.exists():
        local_size = dest.stat().st_size
        if remote_size is None or local_size == remote_size:
            print(f"  [skip] Already downloaded: {dest.name} ({format_size(local_size)})")
            return
        print(
            f"  [warn] Size mismatch for {dest.name} "
            f"(local {local_size} != remote {remote_size}); re-downloading."
        )
        dest.unlink()

    part_path = dest.with_suffix(dest.suffix + ".part")
    if part_path.exists():
        print(f"  [cleanup] Removing incomplete download: {part_path.name}")
        part_path.unlink(missing_ok=True)

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            headers = {"User-Agent": USER_AGENT}
            downloaded = 0

            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as resp:
                total_hdr = resp.headers.get("Content-Length")
                if remote_size is None and total_hdr and total_hdr.isdigit():
                    remote_size = int(total_hdr)

                start_time = time.monotonic()
                with open(part_path, "wb") as out_file:
                    while True:
                        chunk = resp.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        out_file.write(chunk)
                        downloaded += len(chunk)

                        elapsed = max(time.monotonic() - start_time, 0.001)
                        speed_mb = (downloaded / (1024 * 1024)) / elapsed
                        if remote_size:
                            pct = min(100.0, (downloaded / remote_size) * 100)
                            msg = (
                                f"\r  [downloading] {dest.name}: "
                                f"{format_size(downloaded)} / {format_size(remote_size)} "
                                f"({pct:5.1f}%) @ {speed_mb:.1f} MB/s"
                            )
                        else:
                            msg = (
                                f"\r  [downloading] {dest.name}: "
                                f"{format_size(downloaded)} @ {speed_mb:.1f} MB/s"
                            )
                        print(msg, end="", flush=True)

            print()
            part_path.replace(dest)
            return

        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            part_path.unlink(missing_ok=True)
            print(f"\n  [retry {attempt}/{MAX_RETRIES}] Error downloading {dest.name}: {exc}")
            if attempt == MAX_RETRIES:
                raise
            time.sleep(2 ** attempt)


def _ensure_within_dir(base_dir: Path, target_path: Path) -> None:
    """Prevent path traversal outside base_dir during archive extraction."""
    resolved_base = base_dir.resolve()
    resolved_target = target_path.resolve()
    if not resolved_target.is_relative_to(resolved_base):
        raise ValueError(f"Unsafe archive member path: {target_path}")


def _find_7z() -> str | None:
    """Locate 7-Zip executable on PATH or standard Windows install paths."""
    found = shutil.which("7z")
    if found:
        return found
    for candidate in (
        Path(r"C:\Program Files\7-Zip\7z.exe"),
        Path(r"C:\Program Files (x86)\7-Zip\7z.exe"),
    ):
        if candidate.exists():
            return str(candidate)
    return None


def _extract_zip_external(archive_path: Path, extract_dir: Path) -> None:
    """Extract ZIPs using 7-Zip or bsdtar when Python zipfile fails (e.g. Deflate64 or large Zip64 writes)."""
    seven_zip = _find_7z()
    if seven_zip:
        print(f"  [extract] Using 7-Zip ({seven_zip})")
        subprocess.run(
            [seven_zip, "x", "-y", f"-o{extract_dir}", str(archive_path)],
            check=True,
        )
        return

    tar_exe = shutil.which("tar")
    if tar_exe:
        print(f"  [extract] Using tar ({tar_exe})")
        subprocess.run(
            [tar_exe, "-xf", str(archive_path), "-C", str(extract_dir)],
            check=True,
        )
        return

    raise RuntimeError(
        f"Cannot extract {archive_path.name}: compression method not supported by Python zipfile "
        "and neither 7-Zip nor tar was found."
    )


def extract_archive(archive_path: Path, extract_dir: Path) -> None:
    """Safely extract .zip or .tar.gz into extract_dir without deleting archive."""
    marker = extract_dir / f".extracted_{archive_path.name}.ok"
    if marker.exists():
        print(f"  [skip] Already extracted: {extract_dir}")
        return

    if extract_dir.exists():
        print(f"  [cleanup] Removing incomplete extraction: {extract_dir}")
        shutil.rmtree(extract_dir)

    extract_dir.mkdir(parents=True, exist_ok=True)
    print(f"  [extract] {archive_path.name} -> {extract_dir}")

    if archive_path.name.endswith(".tar.gz"):
        with tarfile.open(archive_path, "r:gz") as tf:
            for member in tf.getmembers():
                _ensure_within_dir(extract_dir, extract_dir / member.name)
            tf.extractall(extract_dir)
    elif archive_path.suffix.lower() == ".zip":
        fallback_needed = False
        with zipfile.ZipFile(archive_path, "r") as zf:
            for member in zf.infolist():
                _ensure_within_dir(extract_dir, extract_dir / member.filename)
            try:
                zf.extractall(extract_dir)
            except (NotImplementedError, OSError) as exc:
                print(f"  [extract] Python zipfile failed ({exc}); falling back to external extractor.")
                fallback_needed = True
        if fallback_needed:
            _extract_zip_external(archive_path, extract_dir)
    else:
        raise ValueError(f"Unsupported archive format: {archive_path}")

    marker.write_text("ok\n", encoding="utf-8")


def check_disk_space(dest: Path) -> None:
    """Print available free space on target drive."""
    dest.mkdir(parents=True, exist_ok=True)
    usage = shutil.disk_usage(dest)
    free_gb = usage.free / (1024 ** 3)
    print(f"Target path: {dest} (Free space: {free_gb:.2f} GB)")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download and extract Weather, Agriculture, and Maritime datasets."
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=DEFAULT_DEST,
        help=f"Root destination directory (default: {DEFAULT_DEST})",
    )
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=["all", "weather", "agriculture", "maritime"],
        default=["all"],
        help="Which datasets to process (default: all)",
    )
    parser.add_argument(
        "--noaa-years-count",
        type=int,
        default=2,
        help="Number of most recent NOAA GSOD years to download; 0 = all years (default: 2)",
    )
    parser.add_argument(
        "--noaa-from-year",
        type=int,
        default=None,
        help="Optional start year (inclusive) for NOAA GSOD, e.g. 2015 (overrides --noaa-years-count)",
    )
    parser.add_argument(
        "--noaa-to-year",
        type=int,
        default=None,
        help="Optional end year (inclusive) for NOAA GSOD, e.g. 2026",
    )
    parser.add_argument(
        "--ais-years",
        nargs="+",
        default=["2026"],
        help="One or more years for MarineCadastre AIS Vessel Tracks, e.g. 2024 2025 2026 (default: 2026)",
    )
    parser.add_argument(
        "--skip-extract",
        action="store_true",
        help="Only download compressed archives without extracting.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Discover files and print sizes/paths without downloading.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    selected = set(args.datasets)
    if "all" in selected:
        selected = {"weather", "agriculture", "maritime"}

    raw_root = args.dest / "raw_archives"
    extract_root = args.dest / "extracted"

    if not args.dry_run:
        check_disk_space(args.dest)
        cleanup_incomplete_parts(raw_root)
    else:
        print(f"[DRY RUN] Target path: {args.dest}")

    tasks: list[DownloadTask] = []
    if "weather" in selected:
        print("\nDiscovering NOAA GSOD archives...")
        tasks.extend(
            discover_noaa_tasks(
                raw_root,
                extract_root,
                args.noaa_years_count,
                from_year=args.noaa_from_year,
                to_year=args.noaa_to_year,
            )
        )
    if "agriculture" in selected:
        print("Discovering FAOSTAT archive...")
        tasks.extend(discover_faostat_tasks(raw_root, extract_root))
    if "maritime" in selected:
        print(f"Discovering MarineCadastre AIS tracks for year(s): {', '.join(args.ais_years)}...")
        tasks.extend(discover_ais_tasks(raw_root, extract_root, args.ais_years))

    print(f"\nFound {len(tasks)} archive(s) to process:")
    total_known_bytes = 0
    for task in tasks:
        size = head_content_length(task.url)
        if size:
            total_known_bytes += size
        print(
            f"  - [{task.dataset}] {task.archive_path.name} "
            f"({format_size(size)})\n"
            f"      URL:     {task.url}\n"
            f"      Archive: {task.archive_path}\n"
            f"      Extract: {task.extract_dir}"
        )

    print(f"\nTotal known compressed download size: {format_size(total_known_bytes)}")
    if args.dry_run:
        return 0

    for idx, task in enumerate(tasks, start=1):
        print(f"\n[{idx}/{len(tasks)}] Processing {task.dataset}: {task.archive_path.name}")
        download_file(task.url, task.archive_path)
        if not args.skip_extract:
            extract_archive(task.archive_path, task.extract_dir)

    print("\nAll selected datasets downloaded and extracted successfully.")
    print(f"To free up space later, you can safely delete: {raw_root}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
