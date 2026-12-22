# Natural Resources Big Data Project — Elmendili Cluster Stack & Plan

**Goal:** Build a monitoring (*surveillance*) and predictive analytics (*analyse prédictive*) pipeline integrating **Weather**, **Hydrique (Water)**, **Agriculture**, and **Maritime** data using your **`elmendili/bigdata-hadoop:first`** 3-node cluster (`hadoop-master`, `hadoop-slave1`, `hadoop-slave2`).

---

## 1. Redefined Tech Stack (Aligned with `elmendili/bigdata-hadoop:first`)

### Big Data Cluster (Already on your machine — `hadoop` Docker network)
* **Cluster Nodes:** `hadoop-master`, `hadoop-slave1`, `hadoop-slave2`
* **Distributed Storage (Bronze / Silver / Gold):** **Hadoop HDFS** (`/usr/local/hadoop`) storing partitioned **Parquet** & raw CSVs
* **Distributed Compute & ETL:** **Apache Spark / PySpark** (`SPARK_HOME=/usr/local/spark`) running on YARN/Spark
* **Streaming / Alerts (Optional):** **Apache Kafka** (`KAFKA_HOME=/usr/local/kafka`) if you want real-time alert streaming from weather/maritime events
* **NoSQL Serving (Optional):** **Apache HBase** (`HBASE_HOME=/usr/local/hbase`) if needed for low-latency lookups

### Host / Serving Layer (Python + ML + Web + Power BI)
* **GeoPackage Bridge (Host Python):** **GeoPandas / Pyogrio** (or DuckDB `spatial`) to convert MarineCadastre `.gpkg` files into **Parquet/CSV** before uploading to HDFS (since Spark on Java 8 doesn't natively read `.gpkg` SQLite files)
* **Predictive ML:** **scikit-learn** + `joblib` (trained on exported Gold Parquet/CSV tables, or Spark MLlib + scikit-learn)
* **Web App & Real-Time Power BI API:** **FastAPI** + **Jinja2 Templates**
  * Serves the interactive HTML Surveillance Dashboard (maps & charts)
  * Exposes live JSON/CSV endpoints (`/api/v1/powerbi/...`) for **Power BI → Get Data → Web**

---

## 2. Step-by-Step Execution Plan

### Step 1: Start & Verify the `elmendili` Cluster
1. Start the 3 containers (`hadoop-master`, `hadoop-slave1`, `hadoop-slave2`).
2. Start HDFS (`start-dfs.sh`), YARN (`start-yarn.sh`), and Spark inside `hadoop-master`.
3. Verify Python/PySpark versions inside `hadoop-master` and check HDFS health (`hdfs dfsadmin -report`).
4. **Important note on data access:** `hadoop-master` currently has no host volume mount (`Mounts: []`). You can either:
   - Copy files from `D:\Big Data Datasets\extracted` into `hadoop-master` (`docker cp`) and push to HDFS (`hdfs dfs -put`), **or**
   - Attach a shared volume / run a FastAPI container on the same `hadoop` Docker network.

### Step 2: Prepare & Ingest Bronze Data into HDFS
1. **GeoPackage Pre-Conversion (Host Python):**
   - Convert `AISVesselTracks2026-01.gpkg` .. `2026-06.gpkg` into clean Parquet/CSV (`AISVesselTracks2026-XX.parquet`) on `D:\Big Data Datasets\staging\maritime_ais\`.
2. **Upload Raw/Staged Data to HDFS (`/user/root/natural_resources/bronze/`):**
   - `/bronze/weather_noaa_gsod/2024/`, `2025/`
   - `/bronze/agriculture_faostat/`
   - `/bronze/maritime_ais/`

### Step 3: Distributed ETL with PySpark (Bronze → Silver in HDFS Parquet)
Run PySpark jobs on `hadoop-master` (`spark-submit`) to clean, standardize, and write partitioned **Parquet** to `/user/root/natural_resources/silver/`:
1. **Weather & Hydrique (`spark_silver_weather_hydrique.py`):**
   - Read all 23,800+ NOAA GSOD CSVs in parallel with Spark.
   - Replace sentinel values (`999.9`, `9999.9`, `99.99`) with `NULL`.
   - Convert US units to SI (°C, mm, m/s).
   - Compute **hydrique** features: monthly/seasonal cumulative rainfall (`PRCP`), consecutive dry days, snow depth (`SNDP`), and relative humidity / vapor pressure deficit.
2. **Agriculture (`spark_silver_agriculture.py`):**
   - Join FAOSTAT normalized CSV with `AreaCodes`, `ItemCodes`, and `Elements`.
   - Filter and structure `Area harvested`, `Production`, and `Yield` by country & year.
3. **Maritime (`spark_silver_maritime.py`):**
   - Read staged AIS Parquet/CSV, clean invalid coordinates/speeds (`SOG`), categorize `VesselType`, and compute monthly vessel traffic & spatial grid metrics.

### Step 4: Cross-Domain Integration with Spark SQL (Silver → Gold)
Run `spark_gold_integration.py` to produce analytical Gold tables in `/user/root/natural_resources/gold/` and export compact Gold Parquet/CSV files back to `D:\Big Data Datasets\gold\` for FastAPI, scikit-learn, and Power BI:
1. **Station-to-Country Mapping:** Join NOAA stations with `isd-history.csv` to map weather & hydrique metrics to country codes (`M49` / `ISO3`).
2. **Gold Tables:**
   - `gold_climate_hydrique_monthly` (country/station climate & drought indicators)
   - `gold_agri_climate_nexus` (crop yields + growing-season rainfall/heat/drought)
   - `gold_maritime_monthly` (vessel counts, traffic volume, coastal grid activity)

### Step 5: Predictive Modeling (`scikit-learn`)
Train and save `.joblib` models on the Gold tables:
1. **Hydrique / Drought Risk Model:** Classify/predict next-month water stress from lagged rainfall, temperature, and dry-spell features.
2. **Crop Yield Anomaly Model:** Predict yield/production anomalies from weather + hydrique indicators.
3. **Maritime Traffic Model:** Forecast monthly corridor/vessel activity trends.

### Step 6: FastAPI + Jinja2 Surveillance App & Power BI Real-Time Link
Build a clean FastAPI application (`app/main.py`):
1. **Web UI (Jinja2 Templates):** Surveillance dashboard with interactive maps/charts for Weather, Hydrique, Agriculture, Maritime, and ML predictions.
2. **Power BI Live Endpoints:**
   - `GET /api/v1/powerbi/climate-hydrique`
   - `GET /api/v1/powerbi/agriculture`
   - `GET /api/v1/powerbi/maritime`
   - `GET /api/v1/powerbi/predictions`
   - Connect Power BI Desktop via **Get Data → Web** using `http://localhost:8000/api/v1/powerbi/...` for live refresh.
