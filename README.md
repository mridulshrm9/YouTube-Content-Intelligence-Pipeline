# YouTube Content Intelligence Pipeline

**A serverless, AWS-powered data engineering and analytics platform** that brings fragmented YouTube trending data from 10 countries into one standardized, queryable, always-current analytics environment, built on the Medallion (Bronze → Silver → Gold) architecture.

> Client-simulation project built during the Industry Training Programme 2026, Department of Information Technology, Manipal University Jaipur.

---

## The Problem

YouTube trending data is scattered across regions. Historical trending data sits in separate regional datasets, while fresh data has to be pulled from the YouTube Data API. Without one central platform it is hard to answer the questions that matter:

> *What content is trending, where is it trending, which categories and channels are performing, how is the audience engaging, and how are these trends changing over time?*

## The Solution

A cloud pipeline that ingests **historical (Kaggle) + continuously collected (YouTube Data API)** data, cleans and standardizes it into partitioned Parquet, catalogs it with AWS Glue, queries it with Amazon Athena, and serves live insights through a Power BI dashboard. Failures and abnormal payload sizes are monitored through Amazon SNS email alerts.

**Regions covered (10):** CA, DE, FR, GB, IN, JP, KR, MX, RU, US

---

## Architecture

```
                         ┌─────────────────────────── BRONZE ───────────────────────────┐
 YouTube Data API ──►  EventBridge (schedule) ──► Lambda (ingest) ──► S3 (raw JSON)       │
 Kaggle CSV + JSON ─────────────── AWS CLI upload ───────────────────► S3 (raw CSV/JSON)  │
                         └───────────────────────────────────────────────────────────────┘
                                                      │
                         ┌─────────────────────────── SILVER ───────────────────────────┐
                         │ Lambda (transform): merge · clean · standardize ─► Parquet    │
                         │ S3 (Silver, partitioned by region)                            │
                         │ Glue Crawler ─► Glue Data Catalog (schema)                    │
                         └───────────────────────────────────────────────────────────────┘
                                                      │
                         ┌──────────────────────────── GOLD ─────────────────────────────┐
                         │ Amazon Athena (SQL) ─► insight tables (S3)                    │
                         │ Regional · Category · Channel · Trending Videos · Video Perf. │
                         └───────────────────────────────────────────────────────────────┘
                                                      │
                                            Power BI live dashboard

 Monitoring: Amazon SNS email alerts on Lambda failures (Bronze, Silver) and very large API payloads
```

| Layer | What happens | AWS services |
|-------|--------------|--------------|
| **Bronze** | Raw ingestion, stored exactly as received. Kaggle files are uploaded with the AWS CLI; the YouTube API is called by a scheduled Lambda that writes raw JSON. | EventBridge, Lambda, S3 |
| **Silver** | Kaggle CSV + category JSON are merged, then cleaned and standardized, and the same clean/transform steps are applied to API data. Output is Parquet, partitioned by region. A Glue crawler infers the schema into the Data Catalog. | Lambda, S3, Glue Crawler, Glue Data Catalog |
| **Gold** | Athena runs SQL on Silver through the Glue Catalog to produce business-ready insight tables and to serve the live dashboard. | Athena, Glue Data Catalog, S3 |
| **Monitoring** | Email alerts when a Lambda fails or an API payload is unusually large, so resources can be scaled before the pipeline degrades. | SNS |

---

## Silver-layer transformations

Implemented in [`src/transformation/build_silver.py`](src/transformation/build_silver.py) (local reference implementation of the Lambda transform logic):

- **Merge CSV + JSON:** each region's `{REGION}videos.csv` is enriched with its `{REGION}_category_id.json`, mapping `category_id` → `category_name`
- **Region tagging:** adds a `region` column from the source file
- **Date standardization:** parses Kaggle's `YY.DD.MM` `trending_date` into a real date; parses `publish_time` to UTC timestamps
- **Type enforcement:** numeric columns (`views`, `likes`, `dislikes`, `comment_count`), booleans (`comments_disabled`, `ratings_disabled`, `video_error_or_removed`), and text columns
- **Deduplication:** removes duplicates on `video_id + trending_date + region` (a video trending on different days is *not* a duplicate)
- **Encoding safety:** UTF-8 read with a fallback that replaces malformed bytes instead of failing the whole run
- **Validation report per region:** row counts, unique videos/channels/categories, invalid dates, missing descriptions/categories, remaining duplicates
- **Output:** Snappy-compressed Parquet, partitioned as `silver/region=XX/data.parquet`

[`src/data_profile.py`](src/data_profile.py) is the profiling script used for initial data understanding (shape, types, nulls, duplicates, date ranges, category distribution).

---

## Results

SQL insights produced by Athena across 10 regions:

| Metric | Value |
|--------|-------|
| Videos analysed | **428** |
| Total views | **274M** |
| Likes / Comments | **4M / 315K** |
| Average engagement | **3.11%** |
| Observations / collection batches | **14K / 29** |
| Flagged spikes | **~2K** |

**Key findings**
- **India** ranks #1 for total views and views per hour, but engagement is only ~1.9%. **Germany** leads engagement at ~4.0%.
- **Mexico** and **Japan** have the highest trending scores (~85.5 and ~84.6).
- **Categories 24 and 20** drive the most views; **Category 10** pairs high volume with strong engagement (~4.3%).
- **Marvel Entertainment** trends in all 10 regions, Brawl Stars in 9, Paramount Plus in 7.
- Top video: *Prahaar* trailer (Maddock Films, India), ~41M views and ~1.5M views/hour.

Query outputs are in [`Results and Outputs/`](Results%20and%20Outputs/).

### Power BI dashboard: *YouTube Pulse, Trends & Engagement*

| Page | What it shows |
|------|---------------|
| **01 Overview** | Regional reach and engagement, category breadth, region × category views |
| **02 Content Leaders** | Top videos and channels by views and engagement, with region/category/channel filters |
| **03 Collection & Spikes** | Collection trends, spike severity by region, fastest-rising videos |

Athena reads the latest Silver data through the Glue Data Catalog every time the dashboard is opened, so the numbers stay current. File: [`dashboards/`](dashboards/).

---

## Tech stack

`Amazon S3` · `AWS Lambda` · `Amazon EventBridge` · `Amazon SNS` · `AWS Glue (Crawler + Data Catalog)` · `Amazon Athena` · `Power BI` · `Python` · `pandas` · `PyArrow / Parquet` · `YouTube Data API v3` · `AWS CLI`

---

## Repository structure

```
youtube-content-intelligence/
├── src/
│   ├── data_profile.py                  # initial data understanding
│   └── transformation/build_silver.py   # Silver ETL (CSV + JSON → Parquet)
├── lambda/                              # ingest + transform Lambda functions
├── sql/                                 # Athena queries for the Gold insight tables
├── data/
│   ├── reference/                       # category ID → name JSON (10 regions)
│   └── sample/                          # small sample of the data (full data not committed)
├── dashboards/                          # Power BI report (.pbix / .pdf)
├── Results and Outputs/                 # query results + architecture diagrams
├── requirements.txt
└── README.md
```

## Run the Silver ETL locally

```bash
pip install -r requirements.txt

# 1. Download the Kaggle "Trending YouTube Video Statistics" dataset
# 2. Place the {REGION}videos.csv files in data/raw/
# 3. Keep the {REGION}_category_id.json files in data/reference/

python src/transformation/build_silver.py
# Output: data/processed/silver/region=XX/data.parquet
```

> The full raw and Silver datasets (~750 MB) are not committed. Download the source data from Kaggle and regenerate Silver with the script above.

## Security note

No credentials, access keys or API keys are stored in this repository. AWS access uses IAM roles, and the YouTube API key is kept outside the code (Lambda environment variable / secrets manager).

---

## Key learnings

- Designing a Medallion architecture on a fully serverless AWS stack
- Merging heterogeneous sources (CSV + JSON, batch + API) into one standardized schema
- Partitioned Parquet + Glue Catalog + Athena for cheap, scalable querying
- Operational monitoring with SNS so the pipeline is observable, not just functional

## Author

**Mridul Sharma**, B.Tech Information Technology, Manipal University Jaipur
Project Guide: Dr. Vineeta Soni

[LinkedIn](https://www.linkedin.com/in/YOUR-HANDLE) · [GitHub](https://github.com/YOUR-HANDLE)
