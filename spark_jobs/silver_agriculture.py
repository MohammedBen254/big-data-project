"""Bronze -> Silver ETL for Agriculture (FAOSTAT Crops & Livestock).

Reads the UTF-8 normalized FAOSTAT CSV.GZ from HDFS Bronze, cleans leading
apostrophes on M49 and CPC codes, casts numeric fields, classifies core
agricultural metrics (area_harvested, production, yield, stocks), and writes
partitioned Parquet to HDFS Silver.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

from common import BRONZE_BASE, SILVER_BASE, build_spark

INPUT_PATH = f"{BRONZE_BASE}/agriculture_faostat/faostat_crops_livestock.csv.gz"
OUTPUT_PATH = f"{SILVER_BASE}/agriculture_faostat"


def main() -> None:
    spark = build_spark("Silver-Agriculture-FAOSTAT")

    raw = (
        spark.read.option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", "false")
        .csv(INPUT_PATH)
    )

    silver = (
        raw.select(
            F.trim(F.col("Area Code")).cast(IntegerType()).alias("area_code"),
            F.regexp_replace(F.trim(F.col("Area Code (M49)")), "^'", "").alias("m49_code"),
            F.trim(F.col("Area")).alias("area"),
            F.trim(F.col("Item Code")).cast(IntegerType()).alias("item_code"),
            F.regexp_replace(F.trim(F.col("Item Code (CPC)")), "^'", "").alias("cpc_code"),
            F.trim(F.col("Item")).alias("item"),
            F.trim(F.col("Element Code")).cast(IntegerType()).alias("element_code"),
            F.trim(F.col("Element")).alias("element"),
            F.trim(F.col("Year")).cast(IntegerType()).alias("year"),
            F.trim(F.col("Unit")).alias("unit"),
            F.trim(F.col("Value")).cast(DoubleType()).alias("value"),
            F.trim(F.col("Flag")).alias("flag"),
        )
        .filter(
            F.col("area_code").isNotNull()
            & F.col("item_code").isNotNull()
            & F.col("year").isNotNull()
            & F.col("value").isNotNull()
        )
        .withColumn(
            "metric_type",
            F.when(F.lower(F.col("element")).contains("area harvested"), F.lit("area_harvested"))
            .when(F.lower(F.col("element")).contains("production"), F.lit("production"))
            .when(F.lower(F.col("element")).contains("yield"), F.lit("yield"))
            .when(F.lower(F.col("element")).contains("stocks"), F.lit("stocks"))
            .otherwise(F.lit("other")),
        )
    )

    (
        silver.repartition("metric_type")
        .write.mode("overwrite")
        .partitionBy("metric_type")
        .parquet(OUTPUT_PATH)
    )

    row_count = spark.read.parquet(OUTPUT_PATH).count()
    print(f"[Silver Agriculture] Wrote {row_count:,} FAOSTAT records -> {OUTPUT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
