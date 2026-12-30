# YouTube Trending Analytics Lakehouse (Azure)

An end-to-end data engineering project on Azure. Raw YouTube trending data is ingested with **Azure Data Factory**, processed through a **Bronze / Silver / Gold** medallion architecture in **Azure Databricks** (Delta Lake + Unity Catalog), validated by automated data quality checks, served through **Synapse Serverless SQL**, and visualised in **Power BI**.

![docs](docs/08_power_bi_dashboard.png)

## Architecture

```mermaid
flowchart LR
    A[Kaggle CSV + category JSON] --> B[(ADLS Gen2<br/>landing)]
    B -->|ADF: ForEach country, Copy| C[(bronze)]
    C -->|Databricks Job: bronze_to_silver| D[(silver<br/>Delta)]
    D -->|silver_to_gold| E[(gold<br/>Delta: 5 dims + 1 fact)]
    D -.-> H{{data_quality<br/>26 checks}}
    E -.-> H
    E --> F[Synapse Serverless<br/>views over Delta]
    F --> G[Power BI<br/>Import mode]
```

| Layer | Storage | What happens |
|---|---|---|
| Landing | ADLS `landing` | Raw Kaggle files dropped as-is |
| Bronze | ADLS `bronze` | Files copied per country by ADF, partitioned as `country=IN/` |
| Silver | `yt_trending.silver.videos` | Typed, cleaned, validated, deduplicated |
| Gold | `yt_trending.gold.*` | Star schema (5 dimensions + 1 fact) |
| Serve | Synapse `yt_gold` | 6 views over the Gold Delta tables |

## Tech stack

Azure Data Factory, ADLS Gen2, Azure Databricks (PySpark, Delta Lake, Unity Catalog, Jobs), Azure Synapse Serverless SQL, Power BI, GitHub.

## Data source

[Trending YouTube Video Statistics (Kaggle)](https://www.kaggle.com/datasnaek/youtube-new): daily top trending videos for **India, US and Great Britain**, 14 Nov 2017 to 14 Jun 2018. Each country has a CSV of video snapshots and a JSON of category names.

## Pipeline

### 1. Ingestion (ADF)
Pipeline `pl_ingest_youtube_bronze` takes an array parameter `country_list` (`["IN","US","GB"]`) and runs a **ForEach** with a **Copy activity** per country. A parameterised sink dataset writes to `bronze/youtube/raw/country=<code>/`, so adding a country is a parameter change, not a code change.

### 2. Bronze to Silver (`notebooks/01_bronze_to_silver.py`)
- Read CSVs with `multiLine` and quote escaping (titles and descriptions contain newlines)
- Cast types, parse `trending_date` (`yy.dd.MM`), convert `publish_time` to timestamp
- Split `tags` into an array (`[none]` becomes an empty array)
- Drop rows with invalid `video_id` (must match `^[A-Za-z0-9_-]{11}$`) or unparseable dates
- Deduplicate on `video_id + country + trending_date` using `row_number()`
- Derive `engagement_rate` and `days_to_trend`
- Write as an external Delta table: `yt_trending.silver.videos` (**111,906 rows**)

### 3. Silver to Gold (`notebooks/02_silver_to_gold.py`)
Star schema, **grain: 1 row = 1 video x 1 country x 1 day**.

| Table | Rows | Notes |
|---|---|---|
| `dim_country` | 3 | IN, US, GB |
| `dim_category` | 32 | Parsed from nested category JSON (`explode(items)`) |
| `dim_channel` | 4,449 | Surrogate key on `channel_title` (no channel ID in source) |
| `dim_video` | ~24.7K | One row per `video_id`, latest title wins |
| `dim_date` | 213 | Full generated date range, not just dates present in data |
| `fact_trending_daily` | 111,906 | Integer keys + views, likes, dislikes, comments, engagement, days to trend |

Gold tables are **external Delta tables** in the `gold` container, so both Unity Catalog and Synapse read the same files.

### 4. Orchestration (Databricks Job)
Job `yt_trending_pipeline` runs three dependent tasks:

```
bronze_to_silver  ->  silver_to_gold  ->  data_quality
```

A failing task stops the downstream tasks. See `databricks/yt_trending_pipeline.json`.

### 5. Data quality (`notebooks/03_data_quality.py`)
26 checks, each recorded with expected vs actual and a severity. Any failed **critical** check raises an exception and fails the job; **warnings** are logged and the job continues.

| Layer | Checks |
|---|---|
| Silver | grain duplicates, invalid `video_id`, null `trending_date`, negative `days_to_trend`, engagement rate above 1, null `views` (warning), videos older than 30 days (warning), distinct countries |
| Gold | fact vs silver row count, fact grain duplicates, null keys in any of the 5 fact keys |
| Per dimension (x5) | key unique, key not null, **orphan keys** (fact rows with no matching dimension row) |

### 6. Serving (Synapse Serverless)
Database `yt_gold` (UTF-8 collation so Hindi/Tamil titles stay intact) with an external data source authenticated by the workspace managed identity, and six views using `OPENROWSET(... FORMAT = 'DELTA')`. See `sql/synapse_views.sql`. No dedicated pool is used, so cost is per query scanned.

### 7. Dashboard (Power BI)
Import mode over the Synapse serverless endpoint, with 1-to-many relationships from each dimension to the fact. Country slicer filters every visual through the model relationships.

## Data model

![Star schema](docs/07_power_bi_model_view.png)

## Data quality results

![Data quality results](docs/04_data_quality_result.png)

## Challenges and decisions

| Problem | What I found | Solution |
|---|---|---|
| Corrupt `video_id` values (`#NAME?`, `#VALUE!`, `NaN`) | Excel damage in the India file | Regex validation for the 11-character YouTube ID pattern instead of listing bad values |
| Dedupe still left ~4.7K duplicates | `rank()` gives ties the same rank | Switched to `row_number()` |
| 442 videos with more than one title | Titles edited or differ by country; a plain `distinct()` duplicates dimension rows and inflates fact joins | One row per `video_id`, latest title |
| `SUM(views)` gave 356 billion | Each row is a daily snapshot of cumulative views | Per-video `MAX` (latest snapshot) before summing; engagement rate uses the same logic for likes and comments |
| Dips in monthly trend | 8 days missing at source (10-11 Jan, 8-13 Apr 2018); Nov 2017 and Jun 2018 are partial months | Per-day average measure; documented as a source data gap |
| Null-key check never failed | Filter used AND across keys, so only rows with *all* keys null were counted | Changed to OR |
| Storage account key failed on Databricks serverless | `fs.azure.*` configs are not available on serverless compute | Unity Catalog storage credential (Access Connector) + external locations |
| "File events" permission warning on external locations | Optional feature needing extra Event Grid / Queue roles | Skipped; directory listing is fine at this data size |
| Synapse Power BI relationships | Mixed key types (string vs int, long vs int) break relationships | Enforced integer keys in every dimension and the fact |
| Lakeflow Declarative Pipelines considered | They create managed tables, but Synapse needs plain Delta files in the `gold` container | Kept Jobs + external Delta tables |

## Insights from the dashboard

- Entertainment has the most trending videos, followed by News & Politics and Music
- Weighted engagement rate (likes + comments over views) is around 2.6 percent
- India has the largest number of distinct trending videos of the three countries

## Repository structure

```
adf/            ADF pipeline and dataset JSON
notebooks/      01_bronze_to_silver, 02_silver_to_gold, 03_data_quality
databricks/     Job definition JSON
sql/            Synapse views and external data source
powerbi/        youtube-trending.pbix
docs/           Screenshots
data_sample/    20-row samples of each layer
```

## How to run

1. **Azure resources**: resource group, ADLS Gen2 storage account (hierarchical namespace on) with containers `landing`, `bronze`, `silver`, `gold`, Data Factory, Databricks workspace (Premium), Synapse workspace.
2. **Data**: download the Kaggle dataset and upload the CSV and category JSON files for IN, US and GB to `landing`.
3. **ADF**: import or recreate the pipeline from `adf/`, run it with `country_list = ["IN","US","GB"]`. Check `bronze/youtube/raw/country=IN/`.
4. **Unity Catalog**: create an Access Connector, give it *Storage Blob Data Contributor* on the storage account, create a storage credential and external locations for `bronze`, `silver`, `gold`, then create catalog `yt_trending` with schemas `silver` and `gold`.
5. **Databricks**: import the notebooks, replace `<storage-account>` in the paths, create the three-task job from `databricks/yt_trending_pipeline.json` and run it.
6. **Synapse**: give the workspace managed identity *Storage Blob Data Contributor* on the storage account and run `sql/synapse_views.sql` (set your own master key password).
7. **Power BI**: connect to the serverless SQL endpoint, database `yt_gold`, **Import** mode, load the six views and open `powerbi/youtube-trending.pbix`.

## Cost notes

Built on Azure credits. Databricks runs on serverless compute for the job, Synapse uses only the serverless SQL pool (no dedicated pool), and the source is a static dataset, so the pipeline is run on demand rather than scheduled.

## Limitations

- The source has no `channel_id`, so two different channels with the same title would merge into one `dim_channel` row
- Source data is a snapshot dataset covering about seven months and has missing days
- Full refresh (overwrite) on each run; no incremental load yet

## Future improvements

- Incremental loads with Delta `MERGE` and Auto Loader
- One-click trigger: ADF pipeline calling the Databricks Job
- CI/CD with GitHub Actions (validate JSON, lint notebooks)
- `publish_hour` / `publish_weekday` attributes for timing analysis
- Persist data quality results to a history table