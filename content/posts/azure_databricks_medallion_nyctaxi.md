+++
date = '2026-12-29T20:00:00+05:30'
draft = false
title = 'Building a Medallion Lakehouse on Azure Databricks with NYC Taxi Data'
tags = ['Azure', 'Databricks', 'Unity Catalog', 'Spark', 'Delta Lake', 'Medallion Architecture']
categories = ['data-engineering', 'cloud']
+++

Every data engineering tutorial talks about the "medallion architecture": Bronze, Silver, Gold. It sounds neat on a slide. But what does it actually look like when you build one end to end, from raw files on the internet to a table a business user can query?

That's what I wanted to find out. So I took a real public dataset, **NYC Yellow Taxi trips for January to July 2026**, and built a small lakehouse on **Azure Databricks** with **Unity Catalog**. No fake data and no shortcuts. Just notebooks, Spark, and Delta tables.

This post walks through every step: what I built, why each layer exists, and what I would change before calling it production-ready.

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Part 1: Setting Up Unity Catalog](#part-1-setting-up-unity-catalog)
4. [Part 2: Landing the Raw Data](#part-2-landing-the-raw-data)
5. [Part 3: Bronze Layer: Raw but Queryable](#part-3-bronze-layer-raw-but-queryable)
6. [Part 4: Silver Layer: Cleansed and Enriched](#part-4-silver-layer-cleansed-and-enriched)
7. [Part 5: Gold Layer: Business Ready](#part-5-gold-layer-business-ready)
8. [Part 6: Ad-hoc Analysis](#part-6-ad-hoc-analysis)
9. [What I Would Improve Next](#what-i-would-improve-next)
10. [Summary](#summary)

---

## Architecture Overview

```
┌──────────────────────────────────────┐
│  NYC TLC Public Data (CloudFront)    │
│  ├── yellow_tripdata_2026-01.parquet │
│  ├── ...                             │
│  ├── yellow_tripdata_2026-07.parquet │
│  └── taxi_zone_lookup.csv            │
└──────────────────┬───────────────────┘
                   │  urllib (one-off notebooks)
                   ▼
┌──────────────────────────────────────┐
│  00_landing  (Unity Catalog Volume)  │
│  /Volumes/nyctaxi/00_landing/        │
│     data_sources/                    │
│       ├── nyctaxi_yellow/<yyyy-mm>/  │
│       └── lookup/                    │
└──────────────────┬───────────────────┘
                   │  spark.read.parquet
                   ▼
┌──────────────────────────────────────┐
│  01_bronze                           │
│  └── yellow_trips_raw                │  ◄── raw + processed_timestamp
└──────────────────┬───────────────────┘
                   │  filter, decode, rename
                   ▼
┌──────────────────────────────────────┐
│  02_silver                           │
│  ├── yellow_trips_cleansed           │  ◄── clean, typed, decoded
│  ├── taxi_zone_lookup                │  ◄── reference data
│  └── yellow_trips_enriched           │  ◄── trips + pickup/dropoff zones
└──────────────────┬───────────────────┘
                   │  aggregate
                   ▼
┌──────────────────────────────────────┐
│  03_gold                             │
│  └── daily_trips_summary             │  ◄── one row per day, KPIs
└──────────────────────────────────────┘

All of it lives in ONE Unity Catalog: `nyctaxi`
backed by ADLS Gen2 (abfss://...)
```

### Why Medallion?

| Layer | What it holds | Who uses it | Rule of thumb |
|-------|---------------|-------------|---------------|
| **Landing** | Files exactly as downloaded | Nobody directly | Never modify, only append |
| **Bronze** | Raw data as a Delta table + audit columns | Data engineers | Schema-on-read, no business logic |
| **Silver** | Cleansed, decoded, joined data | Analysts, data scientists | One clean "version of the truth" |
| **Gold** | Aggregated, business-level tables | BI dashboards, stakeholders | Answer a specific question |

The big win: if something goes wrong in Silver (a bad filter, a wrong mapping), you **re-run from Bronze**. You never have to go back to the internet to download data again.

---

## Project Structure

The repo is split by *how often* code runs, which I found to be a clean way to organise a Databricks project:

```
nyctaxi_project/
├── one_off/                                  # Run once, set up the world
│   ├── creating_catalogs_schemas_volume.ipynb
│   ├── backfill_historical_yello_trips.ipynb
│   └── load_taxi_zone_lookup.ipynb
├── transformations/                          # The actual pipeline, re-runnable
│   └── notebooks/
│       ├── 01_bronze/
│       │   └── yellow_trips_raw.ipynb
│       ├── 02_silver/
│       │   ├── yellow_trips_cleansed.ipynb
│       │   ├── taxi_zone_lookup.ipynb
│       │   └── yellow_trips_enriched.ipynb
│       └── 03_gold/
│           └── daily_trip_summary.ipynb
└── ad_hoc/                                   # Exploration, throwaway analysis
    └── yellow_taxi_eda.ipynb
```

| Folder | Purpose |
|--------|---------|
| `one_off/` | Infrastructure and backfills. You run these once (or rarely). |
| `transformations/` | The repeatable pipeline. The number prefix (`01_`, `02_`, `03_`) shows the execution order. |
| `ad_hoc/` | Questions you ask the data. Not part of the pipeline. |

---

## Part 1: Setting Up Unity Catalog

### 1.1 The Three-Level Namespace

Unity Catalog organises everything as `catalog.schema.object`. For this project:

```
nyctaxi                       ◄── Catalog (the project)
├── 00_landing                ◄── Schema
│   └── data_sources          ◄── Volume (for raw files)
├── 01_bronze                 ◄── Schema
├── 02_silver                 ◄── Schema
└── 03_gold                   ◄── Schema
```

Mapping each medallion layer to its own **schema** is simple, and it pays off later: you can grant `SELECT` on `03_gold` to your BI team without exposing raw data.

### 1.2 Create the Catalog, Schemas and Volume

`one_off/creating_catalogs_schemas_volume.ipynb`:

```python
spark.sql("""
    create catalog if not exists nyctaxi
    managed location 'abfss://<container>@<storage-account>.dfs.core.windows.net/<path>'
""")

spark.sql("create schema if not exists nyctaxi.00_landing")
spark.sql("create schema if not exists nyctaxi.01_bronze")
spark.sql("create schema if not exists nyctaxi.02_silver")
spark.sql("create schema if not exists nyctaxi.03_gold")

spark.sql("create volume if not exists nyctaxi.00_landing.data_sources")
```

**Explanation**:

| Statement | Purpose |
|-----------|---------|
| `create catalog ... managed location` | Creates the `nyctaxi` catalog. All **managed tables** in it are physically stored in this ADLS Gen2 path. |
| `abfss://` | The Azure Blob File System (secure) driver, used to access ADLS Gen2 over TLS. |
| `create schema` | One schema per medallion layer. |
| `create volume` | A **Unity Catalog Volume**: governed storage for *non-tabular* files (CSV, Parquet, JSON, images). |
| `if not exists` | Makes the notebook idempotent, so it is safe to re-run. |

**Why a Volume?** Before Volumes existed, people dumped raw files into DBFS or mounted storage, which had no real access control. A Volume gives you a POSIX-like path (`/Volumes/catalog/schema/volume/...`) with Unity Catalog permissions on top. You can use normal Python `open()` and `os.makedirs()` against it, which is exactly what the next step does.

**Note**: The managed location must point to an ADLS Gen2 container that your Unity Catalog metastore can reach through a **storage credential** and **external location**. If your workspace was created with Unity Catalog enabled automatically, a default location is usually already set up.

---

## Part 2: Landing the Raw Data

### 2.1 Backfill Historical Trip Data

The NYC Taxi & Limousine Commission (TLC) publishes monthly Parquet files. `one_off/backfill_historical_yello_trips.ipynb` downloads seven months straight into the Volume:

```python
import urllib.request
import shutil
import os

date_source = ["2026-01", "2026-02", "2026-03", "2026-04",
               "2026-05", "2026-06", "2026-07"]

for date in date_source:
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{date}.parquet"

    response = urllib.request.urlopen(url)

    dir_path = f"/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{date}"
    os.makedirs(dir_path, exist_ok=True)

    local_path = f"{dir_path}/yellow_tripdata_{date}.parquet"

    with open(local_path, 'wb') as f:
        shutil.copyfileobj(response, f)
```

A few things worth pointing out:

- **One folder per month** (`nyctaxi_yellow/2026-01/`). This becomes useful later: a wildcard read picks up every month, and adding August is just a new folder.
- **`shutil.copyfileobj` streams** the HTTP response to disk in chunks. A monthly file is a few dozen MB, and streaming means the file is never fully loaded into driver memory.
- **No Spark here.** This is plain Python running on the driver. Spark is for distributed processing. Downloading 7 files does not need a cluster.

### 2.2 Load the Taxi Zone Lookup

Trips only contain numeric `PULocationID` / `DOLocationID`. To know that `132` means *JFK Airport, Queens*, we need the zone lookup CSV:

```python
url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
response = urllib.request.urlopen(url)

dir_path = "/Volumes/nyctaxi/00_landing/data_sources/lookup"
os.makedirs(dir_path, exist_ok=True)

with open(f"{dir_path}/taxi_zone_lookup.csv", 'wb') as f:
    shutil.copyfileobj(response, f)
```

After both notebooks run, the landing Volume looks like this:

```
/Volumes/nyctaxi/00_landing/data_sources/
├── nyctaxi_yellow/
│   ├── 2026-01/yellow_tripdata_2026-01.parquet
│   ├── 2026-02/yellow_tripdata_2026-02.parquet
│   ├── ...
│   └── 2026-07/yellow_tripdata_2026-07.parquet
└── lookup/
    └── taxi_zone_lookup.csv
```

---

## Part 3: Bronze Layer: Raw but Queryable

`transformations/notebooks/01_bronze/yellow_trips_raw.ipynb`:

```python
from pyspark.sql.functions import *

df = spark.read.format('parquet') \
    .load("/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/*")

df = df.withColumn("processed_timestamp", current_timestamp())

df.write.mode("overwrite").saveAsTable("nyctaxi.01_bronze.yellow_trips_raw")
```

Short notebook, but it does three important things:

| Step | Why it matters |
|------|----------------|
| `load(".../nyctaxi_yellow/*")` | The wildcard reads **all monthly folders** in one go. Spark plans one distributed read across every file. |
| `processed_timestamp` | An **audit column**. Six months from now, when someone asks "when did this row land?", you have an answer. |
| `saveAsTable(...)` | Writes a **managed Delta table** registered in Unity Catalog. Delta is the default format on Databricks, so you get ACID transactions, time travel and schema enforcement without asking for them. |

**Bronze rule**: no business logic. Column names stay as the source has them (`VendorID`, `PULocationID`, `RatecodeID`...). The goal is to turn files into a table, nothing more.

---

## Part 4: Silver Layer: Cleansed and Enriched

Silver is where the real work happens. I split it into three notebooks, each with one job.

### 4.1 Cleansing the Trips

`02_silver/yellow_trips_cleansed.ipynb`

#### Step 1: Filter out bad timestamps

```python
df = spark.read.table("nyctaxi.01_bronze.yellow_trips_raw")

df = df.filter("tpep_pickup_datetime >= '2026-01-01' AND tpep_dropoff_datetime <= '2026-08-01'")
```

Here's something you only learn by actually looking at the data: **the monthly files contain trips outside that month**. Some have pickup dates from years ago, others from the future. These are meter clock errors. Since we loaded January to July, anything outside that window is noise.

#### Step 2: Decode codes into meaningful values

The raw data is full of magic numbers. `VendorID = 2`? `Payment_type = 1`? Nobody querying a dashboard should need a data dictionary open. So Silver decodes them using `when().otherwise()`:

```python
df = df.select(
    when(col("VendorID") == 1, "Creative Mobile Technologies, LLC")
    .when(col("VendorID") == 2, "Curb Mobility, LLC")
    .when(col("VendorID") == 3, "Myle Technologies Inc")
    .when(col("VendorID") == 7, "Helix")
    .otherwise("Unknown").alias("vendor"),

    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    timestamp_diff("MINUTE", df.tpep_pickup_datetime, df.tpep_dropoff_datetime)
        .alias("trip_duration"),

    "passenger_count",
    "trip_distance",

    when(col("RatecodeID") == 1, "Standard rate")
    .when(col("RatecodeID") == 2, "JFK")
    .when(col("RatecodeID") == 3, "Newark")
    .when(col("RatecodeID") == 4, "Nassau or Westchester")
    .when(col("RatecodeID") == 5, "Negotiated fare")
    .when(col("RatecodeID") == 6, "Group ride")
    .otherwise("Unknown").alias("rate_type"),

    "store_and_fwd_flag",
    col("PULocationID").alias("pu_location_id"),
    col("DOLocationID").alias("do_location_id"),

    when(col("Payment_type") == 1, "Credit card")
    .when(col("Payment_type") == 2, "Cash")
    .when(col("Payment_type") == 3, "No charge")
    .when(col("Payment_type") == 4, "Dispute")
    .when(col("Payment_type") == 6, "Voided trip")
    .otherwise("Unknown").alias("payment_type"),

    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge",
    col("Airport_fee").alias("airport_fee"),
    "cbd_congestion_fee",
    "processed_timestamp"
)

df.write.mode("overwrite").saveAsTable("nyctaxi.02_silver.yellow_trips_cleansed")
```

**What changed from Bronze to Silver**:

| Transformation | Before (Bronze) | After (Silver) |
|----------------|-----------------|----------------|
| Decode vendor | `VendorID = 2` | `vendor = 'Curb Mobility, LLC'` |
| Decode rate | `RatecodeID = 2` | `rate_type = 'JFK'` |
| Decode payment | `Payment_type = 1` | `payment_type = 'Credit card'` |
| Derived column | n/a | `trip_duration` in minutes |
| Naming convention | `PULocationID`, `Airport_fee` | `pu_location_id`, `airport_fee` (snake_case) |
| Data quality | Includes 2009 and 2099 pickups | Only Jan to Jul 2026 |

**Tip**: `timestamp_diff("MINUTE", start, end)` is much cleaner than the old approach of `(unix_timestamp(end) - unix_timestamp(start)) / 60`. It's available as a built-in function on recent Databricks Runtimes.

**Why `select` instead of chained `withColumn`?** Every `withColumn` call adds a projection to the logical plan. With 20+ columns, one `select` keeps the plan small and makes the output schema explicit. Anyone reading the notebook sees exactly which columns Silver exposes.

### 4.2 Taxi Zone Lookup as a Reference Table

`02_silver/taxi_zone_lookup.ipynb`:

```python
from pyspark.sql.functions import *
from pyspark.sql.types import *

df = spark.read.format('csv').option('header', True) \
    .load('/Volumes/nyctaxi/00_landing/data_sources/lookup/taxi_zone_lookup.csv')

df = df.select(
    col("LocationID").cast(IntegerType()).alias("location_id"),
    col("Borough").alias("borough"),
    col("Zone").alias("zone"),
    col("service_zone"),
    current_timestamp().alias("effective_date"),
    lit(None).cast(TimestampType()).alias("end_date")
)

df.write.mode("overwrite").saveAsTable("nyctaxi.02_silver.taxi_zone_lookup")
```

Two details I like here:

1. **Explicit cast to `IntegerType`.** CSVs read without `inferSchema` give you strings. The trip table's location IDs are integers, so casting here avoids a type mismatch in the join.
2. **`effective_date` / `end_date` columns.** This is the shape of a **Slowly Changing Dimension Type 2 (SCD2)** table. Right now every row is "current" (`end_date = NULL`). If TLC ever redraws the zone boundaries, you can close old rows and insert new ones without losing history. Adding these columns now is cheap. Retrofitting them later is painful.

### 4.3 Enriching Trips with Zone Names

`02_silver/yellow_trips_enriched.ipynb` joins the lookup **twice**: once for pickup, once for dropoff.

```
yellow_trips_cleansed                taxi_zone_lookup
┌──────────────────┐                ┌──────────────────────┐
│ pu_location_id ──┼── LEFT JOIN ──►│ location_id          │──► pu_borough, pu_zone
│ do_location_id ──┼── LEFT JOIN ──►│ location_id          │──► do_borough, do_zone
└──────────────────┘                └──────────────────────┘
```

```python
df_trips = spark.read.table('nyctaxi.02_silver.yellow_trips_cleansed')
df_zones = spark.read.table('nyctaxi.02_silver.taxi_zone_lookup')

# Join 1: pickup location
df_join1 = df_trips.join(
    df_zones,
    df_trips.pu_location_id == df_zones.location_id,
    'left'
).select(
    df_trips.vendor,
    df_trips.tpep_pickup_datetime,
    df_trips.tpep_dropoff_datetime,
    df_trips.trip_duration,
    df_trips.passenger_count,
    df_trips.trip_distance,
    df_trips.rate_type,
    df_zones.borough.alias("pu_borough"),
    df_zones.zone.alias("pu_zone"),
    df_trips.do_location_id,           # keep for the second join
    df_trips.payment_type,
    # ... fare columns ...
    df_trips.processed_timestamp,
)

# Join 2: dropoff location
df_join_final = df_join1.join(
    df_zones,
    df_join1.do_location_id == df_zones.location_id,
    'left'
).select(
    df_join1.vendor,
    # ...
    df_join1.pu_borough,
    df_zones.borough.alias("do_borough"),
    df_join1.pu_zone,
    df_zones.zone.alias("do_zone"),
    # ... fare columns ...
    df_join1.processed_timestamp,
)

df_join_final.write.mode("overwrite").saveAsTable("nyctaxi.02_silver.yellow_trips_enriched")
```

**Things to notice**:

| Decision | Reason |
|----------|--------|
| `left` join | A trip with an unknown location ID should **not disappear**. A left join keeps the trip and leaves the zone `NULL`. An inner join would silently drop revenue. |
| Two joins on the same table | Same dimension, two roles (pickup and dropoff). In data warehouse terms this is called a **role-playing dimension**. |
| Aliasing (`pu_`, `do_`) right after the join | Without aliases you'd end up with two `borough` columns and an ambiguous-column error. |
| `do_location_id` carried through join 1 | It's needed as the key for join 2, then dropped from the final output. |

**Performance note**: `taxi_zone_lookup` has only ~265 rows. Spark's optimizer (and Databricks' Adaptive Query Execution) will automatically **broadcast** it to every executor, so neither join shuffles the millions of trip rows. You can confirm it by looking for `BroadcastHashJoin` in `df_join_final.explain()`.

---

## Part 5: Gold Layer: Business Ready

Gold answers a specific question. Here it's: *"How is the business doing day by day?"*

`03_gold/daily_trip_summary.ipynb`:

```python
from pyspark.sql.functions import *

df = spark.read.table("nyctaxi.02_silver.yellow_trips_enriched")

df = df.groupBy(df.tpep_pickup_datetime.cast("date").alias("pickup_date")) \
    .agg(
        count("*").alias("total_trips"),
        round(avg("passenger_count"), 1).alias("average_passengers"),
        round(avg("trip_distance"), 1).alias("average_distance"),
        round(avg("fare_amount"), 1).alias("average_fare_per_trip"),
        max("fare_amount").alias("max_fare"),
        min("fare_amount").alias("min_fare"),
        round(sum("total_amount"), 2).alias("total_revenue")
    )

df.write.mode("overwrite").saveAsTable("nyctaxi.03_gold.daily_trips_summary")
```

**Resulting table** (`nyctaxi.03_gold.daily_trips_summary`):

| Column | Meaning |
|--------|---------|
| `pickup_date` | Calendar day (timestamp cast to `date`) |
| `total_trips` | Number of trips that day |
| `average_passengers` | Mean passengers per trip |
| `average_distance` | Mean trip distance (miles) |
| `average_fare_per_trip` | Mean metered fare |
| `max_fare` / `min_fare` | Fare extremes, useful as a quick anomaly detector |
| `total_revenue` | Sum of `total_amount` (fare + tips + tolls + surcharges) |

Millions of trip rows become **~212 rows** (one per day from January to July). That's what Gold should do: small, fast, and ready to plug into a Databricks SQL dashboard or Power BI without any extra modelling.

**Tip**: Keep an eye on `min_fare`. If it's negative, you've found refunds or disputes that leaked through Silver. That's a signal to add a data quality rule there.

---

## Part 6: Ad-hoc Analysis

Once Silver exists, exploring the data is trivial. `ad_hoc/yellow_taxi_eda.ipynb` asks: **which vendor makes the most revenue?**

```python
from pyspark.sql.functions import *

df = spark.read.table("nyctaxi.02_silver.yellow_trips_enriched")

df = df.groupBy("vendor") \
    .agg(round(sum("fare_amount"), 2).alias("vendor_total_revenue")) \
    .orderBy("vendor_total_revenue", ascending=False)

df.display()
```

Because Silver already decoded `VendorID`, the result shows `Curb Mobility, LLC` instead of `2`. That's the payoff of doing the cleansing work once in Silver: every analyst after you gets readable data for free.

The same question in SQL, from the Databricks SQL editor:

```sql
SELECT vendor,
       ROUND(SUM(fare_amount), 2) AS vendor_total_revenue
FROM nyctaxi.02_silver.yellow_trips_enriched
GROUP BY vendor
ORDER BY vendor_total_revenue DESC;
```

---

## What I Would Improve Next

This project is intentionally simple, which makes it a good learning base. It is not production-ready yet. Here is my honest list of what I would change:

| Area | Current state | Next step |
|------|---------------|-----------|
| **Load strategy** | `mode("overwrite")` on every layer: full reprocessing each run | Incremental loads with **Auto Loader** (`cloudFiles`) in Bronze and `MERGE INTO` in Silver |
| **Orchestration** | Notebooks run manually in order | A **Databricks Job** (Lakeflow Jobs) with tasks `bronze → silver → gold` and dependencies between them |
| **Ingestion** | Hard-coded list of months | Parameterise the month with job parameters / widgets and run monthly on a schedule |
| **Data quality** | One date filter | Expectations (e.g. `fare_amount >= 0`, `trip_distance > 0`) using **Lakeflow Declarative Pipelines** (formerly DLT) |
| **Lookup table** | SCD2 columns exist but table is overwritten | Real SCD2 handling with `MERGE` (or `APPLY CHANGES`) |
| **Layout** | Default | **Liquid clustering** on `tpep_pickup_datetime` for faster date-range queries |
| **CI/CD** | Notebooks in Git | **Databricks Asset Bundles** + GitHub Actions to deploy jobs across dev/prod workspaces |
| **Governance** | Single user | Grants per schema, e.g. BI team gets `SELECT` on `03_gold` only |

The last row is my favourite part of Unity Catalog. Because each layer is its own schema, access control is basically one line:

```sql
GRANT USE CATALOG ON CATALOG nyctaxi TO `bi-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA nyctaxi.03_gold TO `bi-analysts`;
```

---

## Summary

Here's what we built, end to end:

1. **Unity Catalog setup**: one catalog (`nyctaxi`), one schema per medallion layer, and a Volume for raw files on ADLS Gen2
2. **Landing**: downloaded 7 months of NYC Yellow Taxi Parquet files plus the zone lookup CSV straight into a governed Volume
3. **Bronze**: converted raw files into a Delta table with an audit timestamp, with no business logic
4. **Silver**: filtered bad timestamps, decoded vendor/rate/payment codes, standardised column names, derived trip duration, and enriched trips with pickup and dropoff zones using a role-playing dimension join
5. **Gold**: aggregated everything into a compact daily KPI table ready for dashboards
6. **Ad-hoc**: showed how clean Silver data makes exploration easy

The medallion architecture isn't magic. It's **separation of concerns applied to data**. Each layer has one job, and you can rebuild any layer from the one below it. Once you've built it once with real data, the Bronze/Silver/Gold slide finally makes sense.

Next up: making this pipeline incremental and scheduling it with Databricks Jobs. Stay tuned.
