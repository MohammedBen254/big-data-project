"""Bronze -> Silver ETL for Weather & Hydrique (NOAA GSOD).

Reads compacted yearly NOAA GSOD CSV.GZ files from HDFS Bronze, cleans sentinel
values, converts US customary units to SI, extracts FRSHTT weather flags, and
derives hydrique (water stress) indicators: relative humidity, vapor pressure
deficit (VPD), and dry-day flags.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

from common import BRONZE_BASE, SILVER_BASE, build_spark

INPUT_PATH = f"{BRONZE_BASE}/weather_noaa_gsod"
OUTPUT_PATH = f"{SILVER_BASE}/weather_hydrique_daily"


def clean_sentinel(col_name: str, sentinel: float):
    """Trim whitespace, cast to double, and replace NOAA sentinel with NULL."""
    val = F.trim(F.col(col_name)).cast(DoubleType())
    return F.when(val.isNull() | (F.abs(val - F.lit(sentinel)) < 1e-4), F.lit(None).cast(DoubleType())).otherwise(val)


def main() -> None:
    spark = build_spark("Silver-Weather-Hydrique-NOAA-GSOD")

    raw = (
        spark.read.option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(INPUT_PATH)
    )

    # 1. Clean sentinel values (NOAA GSOD standard missing codes)
    cleaned = (
        raw.select(
            F.trim(F.col("STATION")).alias("station_id"),
            F.to_date(F.trim(F.col("DATE")), "yyyy-MM-dd").alias("obs_date"),
            F.trim(F.col("LATITUDE")).cast(DoubleType()).alias("latitude"),
            F.trim(F.col("LONGITUDE")).cast(DoubleType()).alias("longitude"),
            F.trim(F.col("ELEVATION")).cast(DoubleType()).alias("elevation_m"),
            F.trim(F.col("NAME")).alias("station_name"),
            clean_sentinel("TEMP", 9999.9).alias("temp_f"),
            clean_sentinel("DEWP", 9999.9).alias("dewp_f"),
            clean_sentinel("SLP", 9999.9).alias("sea_level_pressure_hpa"),
            clean_sentinel("STP", 9999.9).alias("station_pressure_hpa"),
            clean_sentinel("VISIB", 999.9).alias("visib_mi"),
            clean_sentinel("WDSP", 999.9).alias("wdsp_kt"),
            clean_sentinel("MXSPD", 999.9).alias("mxspd_kt"),
            clean_sentinel("GUST", 999.9).alias("gust_kt"),
            clean_sentinel("MAX", 9999.9).alias("max_f"),
            clean_sentinel("MIN", 9999.9).alias("min_f"),
            clean_sentinel("PRCP", 99.99).alias("prcp_in"),
            clean_sentinel("SNDP", 999.9).alias("sndp_in"),
            F.lpad(F.trim(F.col("FRSHTT")), 6, "0").alias("frshtt"),
        )
        .filter(F.col("obs_date").isNotNull() & F.col("station_id").isNotNull())
    )

    # 2. Convert to SI units & extract station country suffix (e.g. "..., NO" -> "NO")
    si = (
        cleaned.withColumn("temp_c", F.round((F.col("temp_f") - 32.0) * (5.0 / 9.0), 2))
        .withColumn("dewp_c", F.round((F.col("dewp_f") - 32.0) * (5.0 / 9.0), 2))
        .withColumn("temp_max_c", F.round((F.col("max_f") - 32.0) * (5.0 / 9.0), 2))
        .withColumn("temp_min_c", F.round((F.col("min_f") - 32.0) * (5.0 / 9.0), 2))
        .withColumn("prcp_mm", F.round(F.col("prcp_in") * 25.4, 2))
        .withColumn("snow_depth_cm", F.round(F.col("sndp_in") * 2.54, 2))
        .withColumn("wind_speed_ms", F.round(F.col("wdsp_kt") * 0.514444, 2))
        .withColumn("wind_max_ms", F.round(F.col("mxspd_kt") * 0.514444, 2))
        .withColumn("wind_gust_ms", F.round(F.col("gust_kt") * 0.514444, 2))
        .withColumn("visibility_km", F.round(F.col("visib_mi") * 1.60934, 2))
        .withColumn(
            "station_country_code",
            F.when(
                F.col("station_name").contains(","),
                F.trim(F.element_at(F.split(F.col("station_name"), ","), -1)),
            ).otherwise(F.lit(None)),
        )
    )

    # 3. Hydrique features (Magnus saturation/actual vapor pressure -> RH & VPD)
    es_kpa = F.lit(0.6108) * F.exp((F.lit(17.27) * F.col("temp_c")) / (F.col("temp_c") + F.lit(237.3)))
    ea_kpa = F.lit(0.6108) * F.exp((F.lit(17.27) * F.col("dewp_c")) / (F.col("dewp_c") + F.lit(237.3)))

    silver = (
        si.withColumn("_es", es_kpa)
        .withColumn("_ea", ea_kpa)
        .withColumn(
            "rel_humidity_pct",
            F.when(
                F.col("_es").isNotNull() & F.col("_ea").isNotNull() & (F.col("_es") > 0),
                F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), (F.col("_ea") / F.col("_es")) * 100.0)), 1),
            ),
        )
        .withColumn(
            "vpd_kpa",
            F.when(
                F.col("_es").isNotNull() & F.col("_ea").isNotNull(),
                F.round(F.greatest(F.lit(0.0), F.col("_es") - F.col("_ea")), 3),
            ),
        )
        .withColumn(
            "is_dry_day",
            F.when(F.col("prcp_mm").isNull(), F.lit(None).cast(IntegerType()))
            .when(F.col("prcp_mm") < 1.0, F.lit(1))
            .otherwise(F.lit(0)),
        )
        .withColumn("is_fog", F.substring(F.col("frshtt"), 1, 1).cast(IntegerType()))
        .withColumn("is_rain", F.substring(F.col("frshtt"), 2, 1).cast(IntegerType()))
        .withColumn("is_snow", F.substring(F.col("frshtt"), 3, 1).cast(IntegerType()))
        .withColumn("is_hail", F.substring(F.col("frshtt"), 4, 1).cast(IntegerType()))
        .withColumn("is_thunder", F.substring(F.col("frshtt"), 5, 1).cast(IntegerType()))
        .withColumn("is_tornado", F.substring(F.col("frshtt"), 6, 1).cast(IntegerType()))
        .withColumn("year", F.year(F.col("obs_date")))
        .withColumn("month", F.month(F.col("obs_date")))
        .drop(
            "temp_f", "dewp_f", "max_f", "min_f", "prcp_in", "sndp_in",
            "visib_mi", "wdsp_kt", "mxspd_kt", "gust_kt", "frshtt", "_es", "_ea",
        )
    )

    (
        silver.repartition("year", "month")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(OUTPUT_PATH)
    )

    row_count = spark.read.parquet(OUTPUT_PATH).count()
    print(f"[Silver Weather & Hydrique] Wrote {row_count:,} daily records -> {OUTPUT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
