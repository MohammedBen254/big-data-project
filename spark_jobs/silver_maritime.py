"""Bronze -> Silver ETL for Maritime (MarineCadastre AIS Vessel Tracks).

Reads staged monthly AIS CSV.GZ files from HDFS Bronze, validates coordinates
and timestamps, maps AIS vessel type codes to standard categories, computes
0.5-degree spatial grid cells and approximate track bounding-box span (km),
and writes partitioned Parquet to HDFS Silver.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType

from common import BRONZE_BASE, SILVER_BASE, build_spark

INPUT_PATH = f"{BRONZE_BASE}/maritime_ais"
OUTPUT_PATH = f"{SILVER_BASE}/maritime_ais"


def main() -> None:
    spark = build_spark("Silver-Maritime-AIS")

    raw = (
        spark.read.option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(INPUT_PATH)
    )

    typed = (
        raw.select(
            F.col("object_id").cast(LongType()).alias("object_id"),
            F.col("mmsi").cast(LongType()).alias("mmsi"),
            F.trim(F.col("vessel_name")).alias("vessel_name"),
            F.trim(F.col("imo")).alias("imo"),
            F.trim(F.col("call_sign")).alias("call_sign"),
            F.col("vessel_type").cast(IntegerType()).alias("vessel_type"),
            F.trim(F.col("vessel_type_name")).alias("vessel_type_name"),
            F.col("navigation_status").cast(IntegerType()).alias("navigation_status"),
            F.col("vessel_length").cast(DoubleType()).alias("vessel_length_m"),
            F.col("width").cast(DoubleType()).alias("vessel_width_m"),
            F.col("draft").cast(DoubleType()).alias("vessel_draft_m"),
            F.col("cargo").cast(IntegerType()).alias("cargo_code"),
            F.trim(F.col("transceiver")).alias("transceiver"),
            F.col("duration_minutes").cast(IntegerType()).alias("duration_minutes"),
            F.to_timestamp(F.col("start_time")).alias("start_time"),
            F.to_timestamp(F.col("end_time")).alias("end_time"),
            F.col("min_lon").cast(DoubleType()).alias("min_lon"),
            F.col("max_lon").cast(DoubleType()).alias("max_lon"),
            F.col("min_lat").cast(DoubleType()).alias("min_lat"),
            F.col("max_lat").cast(DoubleType()).alias("max_lat"),
            F.col("centroid_lon").cast(DoubleType()).alias("centroid_lon"),
            F.col("centroid_lat").cast(DoubleType()).alias("centroid_lat"),
            F.trim(F.col("year_month")).alias("year_month"),
        )
        .filter(
            F.col("mmsi").isNotNull()
            & F.col("centroid_lon").between(-180.0, 180.0)
            & F.col("centroid_lat").between(-90.0, 90.0)
            & (F.col("duration_minutes").isNull() | (F.col("duration_minutes") >= 0))
        )
    )

    # Approximate bounding-box diagonal span in km (equirectangular approximation)
    dlat_km = (F.col("max_lat") - F.col("min_lat")) * F.lit(111.32)
    dlon_km = (
        (F.col("max_lon") - F.col("min_lon"))
        * F.lit(111.32)
        * F.cos(F.radians(F.col("centroid_lat")))
    )

    silver = (
        typed.withColumn(
            "vessel_category",
            F.when(F.col("vessel_type").between(70, 79), F.lit("Cargo"))
            .when(F.col("vessel_type").between(80, 89), F.lit("Tanker"))
            .when(F.col("vessel_type").between(60, 69), F.lit("Passenger"))
            .when(F.col("vessel_type") == 30, F.lit("Fishing"))
            .when(F.col("vessel_type").isin(31, 32, 52), F.lit("Tug_Tow"))
            .when(F.col("vessel_type").isin(36, 37), F.lit("Pleasure"))
            .when(F.col("vessel_type").between(50, 59), F.lit("Special_Service"))
            .otherwise(F.lit("Other")),
        )
        .withColumn("grid_lat", F.floor(F.col("centroid_lat") * 2.0) / 2.0)
        .withColumn("grid_lon", F.floor(F.col("centroid_lon") * 2.0) / 2.0)
        .withColumn("bbox_span_km", F.round(F.sqrt(dlat_km * dlat_km + dlon_km * dlon_km), 2))
        .withColumn("track_date", F.to_date(F.col("start_time")))
    )

    (
        silver.repartition("year_month")
        .write.mode("overwrite")
        .partitionBy("year_month")
        .parquet(OUTPUT_PATH)
    )

    row_count = spark.read.parquet(OUTPUT_PATH).count()
    print(f"[Silver Maritime] Wrote {row_count:,} AIS track records -> {OUTPUT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
