# CDE Bite Data Platform

**Building an end-to-end data platform for a food delivery business**

CDE Bite is an on-demand food delivery business operating in Lisbon, Porto, Braga and Coimbra, Portugal. Its data comes from different systems: a transaction database, Google Sheets managed by business teams, and application and courier tracking data stored in Amazon S3.

The goal of this project was to bring these sources together into one data platform so that the business could understand its delivery operations, order revenue, customer behaviour, marketing campaigns and courier costs.

I built this project as part of the [Core Data Engineers Cohort 3 capstone](https://github.com/coredataengineers/CDE-Capstone-Project-Cohort-3). It gave me the opportunity to work through the entire data engineering process, from understanding the source data and choosing an ingestion strategy to building tested analytical models and automating the pipeline.

**Project at a glance:** 12 source datasets, 3 types of data sources, 1 end-to-end Airflow DAG, and 5 fact tables with 5 shared dimensions.

## Contents

- [Understanding the business problem](#understanding-the-business-problem)
- [Architecture](#architecture)
- [Tools and why I chose them](#tools-and-why-i-chose-them)
- [Data sources and ingestion](#data-sources-and-ingestion)
- [Orchestrating the pipeline with Airflow](#orchestrating-the-pipeline-with-airflow)
- [Loading data into Snowflake](#loading-data-into-snowflake)
- [Transforming and modelling data with dbt](#transforming-and-modelling-data-with-dbt)
- [Data quality and business findings](#data-quality-and-business-findings)
- [Infrastructure and security](#infrastructure-and-security)
- [Containerization and CI/CD](#containerization-and-cicd)
- [Repository structure](#repository-structure)
- [How to reproduce the project](#how-to-reproduce-the-project)
- [Project requirements](#project-requirements)
- [What I learned and what I would improve](#what-i-learned-and-what-i-would-improve)

## Understanding the business problem

Before deciding how to build the pipeline, I needed to understand what each dataset represented and how it related to the business.

For example, an order in the transaction database tells me the order amount and whether the order was delivered. But it does not tell me the restaurant's commission agreement, how much the courier was paid, or whether the customer later received a refund. Those details live in other systems.

Bringing the data together makes it possible to answer questions such as:

- How many orders are completed, cancelled or still in progress?
- At which stage of the delivery process are delays occurring?
- How much revenue does the business generate from orders after considering commissions, discounts and other costs?
- Are promotional discounts being applied according to the campaign rules?
- What can application sessions and GPS data tell us about customers and delivery operations?

This was an important part of the project because simply loading all the data into a warehouse would not answer these questions. The data still needed to be cleaned, related correctly and modelled in a way that makes sense for analysis.

## Architecture

I followed an **ELT (Extract, Load, Transform)** approach. Rather than cleaning the data as I extracted it, I first stored the source records in S3 as Parquet files, loaded them into Snowflake, then used dbt to perform the transformations.

This allows me to retain the original data for investigation or reprocessing if something goes wrong downstream.

```mermaid
flowchart LR
    subgraph Sources["Source systems"]
        PG["Supabase PostgreSQL<br/>6 tables"]
        GS["Private Google Sheets<br/>4 trackers"]
        S3SRC["Source S3<br/>2 Parquet streams"]
    end
    subgraph Ingestion["Ingestion"]
        PA["PyAirbyte<br/>Postgres connector"]
        PS["PyAirbyte<br/>Sheets connector"]
        CLI["AWS CLI<br/>s3 sync"]
    end
    PG --> PA
    GS --> PS
    S3SRC --> CLI
    PA --> LAKE["Amazon S3 data lake<br/>Raw Parquet"]
    PS --> LAKE
    CLI --> LAKE
    PA <-->|"Incremental checkpoints"| STATE["Persistent DuckDB state"]
    LAKE --> CHANGE{"Business data changed?"}
    CHANGE -->|"Yes"| COPY["Snowflake external stages<br/>COPY INTO"]
    CHANGE -->|"No"| SKIP["Skip RAW and dbt<br/>Notify"]
    COPY --> RAW["RAW"]
    subgraph DBT["dbt Core on Snowflake"]
        STG["STAGING<br/>Standardized views"]
        INT["INTERMEDIATE<br/>Business logic views"]
        MART["MARTS<br/>5 facts + 5 dimensions"]
        STG --> INT --> MART
    end
    RAW --> STG
    MART --> BASE["Commit processing baseline"]
    BASE --> EMAIL["Success notification"]
    MART --> BI["Analytics / BI / ML"]
    AF["Apache Airflow<br/>Schedule, dependencies, monitoring"] -.-> Ingestion
    AF -.-> CHANGE
    AF -.-> COPY
    AF -.-> DBT
    TF["Terraform<br/>Infrastructure definitions"] -.-> LAKE
    TF -.-> COPY
    CI["GitHub Actions<br/>Lint, build, smoke test"] --> HUB["Docker Hub<br/>Validated runtime image"]
    HUB -.-> AF
```

The diagram shows the journey of the data from the three sources to the final analytical tables. Airflow coordinates the process, but the individual tools perform the actual extraction, loading and transformation.

## Tools and why I chose them

| Tool | How I used it and why |
| --- | --- |
| PyAirbyte | Extracts data from PostgreSQL and Google Sheets. I could reuse Airbyte's existing connectors without running a separate Airbyte server. |
| AWS CLI | Copies the existing Parquet files between S3 buckets. There was no need to read and rewrite data that was already in the required format. |
| Amazon S3 | Holds the raw data centrally, so it can be loaded again or inspected if necessary. |
| Parquet / Snappy | Stores records in a compressed, column-based format suitable for analytical workloads. |
| Snowflake | Houses the warehouse and performs SQL transformations without moving the data out of the warehouse. |
| dbt Core | Organizes SQL transformations into models, documents their relationships and runs data quality tests. |
| Apache Airflow 3.3.2 | Schedules the pipeline, manages task dependencies, retries and notifications. |
| Terraform | Defines the cloud resources in code and tracks their state. |
| Docker and Docker Compose | Packages the application and its dependencies, and provides a consistent local runtime. |
| GitHub Actions, Ruff and Docker Hub | Automatically check the code, test the Docker image and publish a validated image. |

One of the lessons from this project was that different tools can work together without all performing the same function. Airflow does not need to extract every source itself; it can tell the tools responsible for each source when to run and what should happen next.

## Data sources and ingestion

The project has 12 datasets across the three sources listed in the brief: six transactional tables, four spreadsheets and two event streams.

I did not apply the same ingestion strategy to every dataset. I considered how frequently its records change, whether I could identify new or updated records reliably, and what format was already available.

### Supabase PostgreSQL

| Dataset | What the data represents | Strategy |
| --- | --- | --- |
| `orders` | Orders, amounts, delivery status and lifecycle timestamps | Incremental |
| `payments` | Individual payment attempts and their outcomes | Incremental |
| `restaurants` | Restaurant profiles, locations and cuisine | Incremental |
| `users` | Customer profiles and account details | Incremental |
| `order_items` | Individual food items purchased in an order | Full refresh |
| `couriers` | Courier details and vehicle information | Full refresh |

For `orders`, `payments`, `restaurants` and `users`, I used the `updated_at` field. This tells the PostgreSQL connector which records have been added or changed since the previous successful extraction.

I used PyAirbyte's persistent DuckDB state cache to remember the last extraction checkpoint. For example, if a run is interrupted after a successful sync, the next extraction can resume from the saved connector state rather than starting from the beginning.

The `order_items` and `couriers` tables do not have a dependable update timestamp, so I chose to extract them in full instead of assuming that old records would never change.

**Why PyAirbyte?**

Earlier in the project, I explored custom Python extraction and Airbyte Cloud. I eventually moved to PyAirbyte to keep ingestion within the Airflow workflow while taking advantage of the existing connectors and their state management.

The final implementation uses standard timestamp-based replication, not log-based change data capture (CDC). This means it depends on the source updating its timestamps correctly and does not automatically detect hard deletes. The earlier 60-minute custom lookback in the source configuration is not the mechanism used by the final PyAirbyte script.

I also encountered a connector compatibility problem when restoring saved state. The solution was to exclude optional null fields when serializing state for PostgreSQL connector 3.8.13 with PyAirbyte 0.71.3. Connector images are pinned by digest, so this behaviour can be studied and retested during upgrades.

The [Supabase ingestion script](airflow/dags/include/ingest_supabase.py) retrieves credentials from AWS SSM Parameter Store at runtime and connects over SSL.

![Supabase incremental ingestion checkpoints](images/pyairbyte_supabase_incremental_checkpoints.png)

### Google Sheets

| Dataset | What it tells us |
| --- | --- |
| `courier_shifts_incentives` | When couriers were scheduled to work and their compensation and incentives |
| `marketing_campaigns_promos` | Campaigns, promo codes, eligibility and discount rules |
| `restaurant_commission_contracts` | The commission rates agreed with restaurants and when those rates apply |
| `support_refunds_disputes` | Customer support cases, refunds and related financial adjustments |

I copied the spreadsheets into a private Google account and granted a Google service account access to them. The [ingestion script](airflow/dags/include/ingest_google_sheets.py) extracts the configured sheets through PyAirbyte.

Since these files are relatively small and do not contain reliable update timestamps, I chose a full refresh. Each run produces an export of the current spreadsheet records.

This is simpler than trying to identify individual edits, but there is a trade-off: even when nobody changes the spreadsheet, an export can still produce new files and extraction metadata. The raw files are appended to S3, so a full refresh does not automatically remove deleted source rows or guarantee that only the latest snapshot remains. To prevent unnecessary downstream processing, I added a separate business-data change detection step.

### Application events and courier GPS data

| Dataset | What it tells us |
| --- | --- |
| `app_events` | Actions recorded within an application session, such as browsing and checkout activity |
| `driver_gps_pings` | Courier locations, timestamps and speed observations during deliveries |

The source already contained partitioned Parquet files. I used [an AWS CLI sync script](airflow/dags/include/ingest_clickstream.sh) to copy new or modified Parquet objects into the raw data lake, preserving their original partition structure.

I chose object synchronization instead of a separate Python extraction process because the files were already in the format I needed. The script does not assume that only today's files will arrive, which helps when older partitions are delivered late. It also does not automatically delete objects from the destination.

For corrections to objects that Snowflake has already loaded, a controlled reload may still be required.

### Organizing the S3 data lake

I grouped the raw files according to their source and dataset so they are easy to locate. This also makes it easier to create separate Snowflake stages for each source.

```text
s3://<data-lake-bucket>/
└── raw/
    ├── supabase/
    │   └── cde_capstone_project/
    │       ├── orders/
    │       ├── payments/
    │       ├── restaurants/
    │       ├── users/
    │       ├── couriers/
    │       └── order_items/
    ├── google_sheets/
    │   ├── courier_shifts_incentives/Sheet1/
    │   ├── marketing_campaigns_promos/Sheet1/
    │   ├── restaurant_commission_contracts/Sheet1/
    │   └── support_refunds_disputes/Sheet1/
    └── clickstream/
        ├── app_events/...
        └── driver_gps_pings/...
```

## Orchestrating the pipeline with Airflow

During development, I first worked with separate DAGs for the different stages of the pipeline. Once the ingestion, loading and transformation processes were working, I combined them into one DAG so that a single trigger could run the complete workflow.

The final DAG is [`cdebite_end_to_end_pipeline`](airflow/dags/dag_cdebite_pipeline.py).

- Scheduled daily at **6:00 AM WAT (Africa/Lagos)**.
- Only one active run is allowed at a time.
- Automatic retries and failure notifications are enabled.
- Historical catch-up is disabled; backfills are handled intentionally.
- The DAG starts paused so the runtime connections can be configured first.

```mermaid
flowchart TD
    A["Prepare pre-ingestion inventory"]
    A --> B["Ingest Supabase"]
    A --> C["Ingest Google Sheets"]
    A --> D["Sync clickstream"]
    B --> E["Detect business-data changes"]
    C --> E
    D --> E
    E --> F{"Branch on status"}
    F -->|"NO_NEW_DATA"| G["Notify: no new data"]
    F -->|"CHANGED"| H["Snowflake RAW loading"]
    H --> I["dbt debug"]
    I --> J["dbt build: staging"]
    J --> K["dbt build: intermediate"]
    K --> L["dbt build: marts"]
    L --> M["Commit successful processing baseline"]
    M --> N["Notify: success"]
```

The three ingestion tasks can run independently. Snowflake loading only begins once the required ingestion tasks have succeeded and the change-detection step confirms that there is new business data. The dbt layers then run in order, followed by the final success notification.

### How I avoided unnecessary processing

One challenge I discovered was that a new Parquet file does not necessarily mean new business data. Google Sheets, for example, can produce a fresh export of exactly the same records.

If I simply checked whether a new file existed in S3, the pipeline could unnecessarily load data into Snowflake and rebuild the dbt models every day.

To solve this, I added [business-data change detection](airflow/dags/include/detect_data_changes.py):

1. Record the existing S3 file inventory before ingestion.
2. Compare the actual business records in the extracted data, ignoring Airbyte-generated metadata. For clickstream data, compare the S3 object inventory, including ETags.
3. Compare the result with the last successfully processed dataset.
4. If there are changes, continue to Snowflake and dbt. If there are none, skip those tasks and send a no-new-data notification.
5. Save the new processing baseline only after the downstream workflow succeeds.

I learned that remembering what has been **extracted** is not the same as remembering what has been **successfully processed**. The connector checkpoint, Snowflake file-load history and the processing baseline each serve a different purpose.

For example, if data reaches S3 but a dbt model fails, the successful-processing baseline must not advance. Otherwise, the next run could incorrectly conclude that nothing remains to be processed.

This supports logical idempotency: rerunning unchanged data should not duplicate analytical results or unnecessarily rebuild the warehouse. It is not a guarantee of exactly-once writes across all systems. The fingerprints also require scanning records or file inventories, so this approach would need further optimization at a larger scale.

![Successful end-to-end Airflow execution](images/airflow_end_to_end_pipeline_success.png)

![Airflow detecting that there is no new business data](images/pipeline_no_new_data_detection.png)

## Loading data into Snowflake

I created the `CDEBYTE` database and the `CDEBYTE_WH` compute warehouse in Snowflake. The warehouse is divided into layers, each with a different responsibility:

| Schema | Purpose |
| --- | --- |
| RAW | Holds source records and metadata before business transformations |
| STAGING | Cleans and standardizes each source |
| INTERMEDIATE | Combines related data and applies business rules |
| MARTS | Holds the final tables for reporting and analysis |

Instead of manually downloading files from S3, I configured three Snowflake external stages: `SUPABASE_STAGE`, `GOOGLE_SHEETS_STAGE` and `CLICKSTREAM_STAGE`. An external stage tells Snowflake where to find files, while the Parquet file format tells it how to read them.

During the initial setup, I used `INFER_SCHEMA` to inspect the structure of the Parquet files and create the raw tables with `CREATE TABLE ... USING TEMPLATE`. I included source names in the table names, such as `RAW.SUPABASE_ORDERS`, so that the source of a table is clear.

The [loading SQL scripts](snowflake/sql/loading) use `COPY INTO`, executed by Airflow's SQL operator. I set `FORCE = FALSE` to avoid unnecessarily forcing already-loaded files to be loaded again, and `PURGE = FALSE` to retain the raw files in S3.

I also added metadata to help trace warehouse records back to their origins:

| Metadata column | What it records |
| --- | --- |
| `_SOURCE_FILENAME` | The file a record came from |
| `_SOURCE_FILE_ROW_NUMBER` | The record's position in that file |
| `_SOURCE_FILE_CONTENT_KEY` | Identifier for the file contents |
| `_SOURCE_FILE_LAST_MODIFIED` | When the source file was last modified |
| `_WAREHOUSE_SCAN_STARTED_AT` | When Snowflake started scanning the file |

The Airbyte extraction timestamp and raw identifiers are also available where the connector supplies them.

Avoiding repeated file loads is useful, but it does not prevent duplicate business records from appearing across different files. That is one reason deduplication is part of the dbt transformation layer.

## Transforming and modelling data with dbt

Once the data was in Snowflake, I spent time profiling it before building the analytical models. Understanding the relationships, timestamps, duplicates and missing values helped me decide how to transform the data.

The [dbt project](dbt_cdebite) is divided into three layers.

### 1. Staging — making the data consistent

The staging models correspond to the raw source tables. I used them to rename columns, trim text, normalize values, cast dates and numbers to the correct types, and remove duplicate business records where necessary.

For example, multiple payment attempts can legitimately belong to the same order. I therefore deduplicated payment records by `payment_id`, using the latest update timestamp and ingestion metadata to choose the appropriate record. Deduplicating by `order_id` would have removed valid payment attempts.

### 2. Intermediate — adding business meaning

This layer is where I combined data and applied business logic. I kept the calculations separate from the final marts so that they could be tested, reused and understood.

| Area | What I implemented |
| --- | --- |
| Orders | Calculated preparation, pickup and delivery durations; summarized order items |
| Finance | Summarized payment attempts and refunds; matched each order to the commission agreement in effect at the time |
| Marketing | Evaluated expected discounts and eligibility; expanded campaigns targeting `ALL` cities without duplicating orders |
| Customer behaviour | Grouped application events into sessions |
| Logistics | Built GPS segments, calculated observed distance, handled overnight shifts and allocated courier compensation |

Some of the most important decisions came from looking closely at the data:

- **Avoiding duplicate totals:** an order may contain three items and two payment attempts. Joining both tables directly to the order could create six rows and inflate revenue. I aggregated each source to the intended level of detail before combining them.
- **Historical commission rates:** the commission applicable to an order is the one valid when the order occurred, not necessarily the restaurant's latest rate.
- **Campaign targeting:** `ALL` was interpreted to include Braga, Coimbra, Lisbon and Porto, rather than being treated as an additional city.
- **GPS distances:** I calculated distances between valid consecutive location observations. These describe observed movement, not necessarily the exact route travelled on roads.
- **Courier shifts and costs:** direct matching between pickups and shift windows had low coverage. I retained the mismatch as a finding, accounted for shifts crossing midnight and allocated courier-month compensation across eligible delivered orders for reporting. This is an allocation estimate, not the actual cost of each individual delivery.

### 3. Marts — preparing the data for analysis

I chose a fact constellation model rather than putting everything into a single large table.

A fact table records a business activity at a particular level of detail (its grain). A dimension describes the people, dates, places or other attributes involved in those activities.

For instance, the order fact contains one row per order, while the payment fact contains one row per payment attempt. These are both useful, but their rows do not represent the same thing.

#### Five fact tables

| Fact | What one row represents | Use |
| --- | --- | --- |
| `fct_orders` | One order | Order economics and delivery performance |
| `fct_order_items` | One order line item | Product categories and basket analysis |
| `fct_payments` | One payment attempt | Payment success, failure and retries |
| `fct_app_sessions` | One observed application session | Engagement and checkout activity |
| `fct_courier_shifts` | One courier shift | Shift performance and compensation |

#### Five shared dimensions

| Dimension | Description |
| --- | --- |
| `dim_date` | Calendar attributes for consistent time-based reporting |
| `dim_users` | Customer details |
| `dim_restaurants` | Restaurant, cuisine and location details |
| `dim_couriers` | Courier and vehicle attributes |
| `dim_promotions` | Promotion and campaign information |

```mermaid
flowchart LR
    subgraph Dimensions["Conformed dimensions"]
        DD["dim_date"]
        DU["dim_users"]
        DR["dim_restaurants"]
        DC["dim_couriers"]
        DP["dim_promotions"]
    end
    subgraph Facts["Business process facts"]
        FO["fct_orders"]
        FI["fct_order_items"]
        FP["fct_payments"]
        FA["fct_app_sessions"]
        FS["fct_courier_shifts"]
    end
    DD --> FO & FI & FP & FA & FS
    DU --> FO & FI & FP & FA
    DR --> FO & FI & FP & FA
    DC --> FO & FI & FP & FS
    DP --> FO & FI & FP & FA
    FO -. "Order context" .-> FI & FP & FA
```

The facts share dimensions where they are relevant. For example, orders and courier shifts can both be studied by courier and date. However, an analyst should still be careful to aggregate facts to a compatible grain before joining them.

The relationships and tests are defined in the [fact model YAML](dbt_cdebite/models/marts/facts/_facts__models.yml) and [dimension model YAML](dbt_cdebite/models/marts/dimensions/_dimensions__models.yml).

![dbt lineage from staging to intermediate and mart models](images/dbt/dbt_lineage.png)

I materialized staging and intermediate models as views to keep the transformation logic reusable. The marts are tables so analysts can query the final output without rebuilding the underlying calculations for every query. Views may be more expensive to query as data grows, while mart tables require compute to rebuild.

## Data quality and business findings

I used data profiling to guide the transformations and dbt tests to help validate the final results. The tests include uniqueness, non-null checks, accepted values and relationships between models.

With Airflow, I can run `dbt debug` followed by `dbt build` on staging, intermediate and marts in sequence. If a required build fails, the downstream stages cannot continue as though the data were valid.

![Successful dbt model builds and test results](images/dbt/dbt_build_results.png)

### What I discovered during profiling

These are findings from the capstone data at the time I profiled it. They are not live dashboard values.

| Finding | What I observed | What it means for the business |
| --- | --- | --- |
| Orders | Of 15,500 orders, 12,402 were delivered and 1,098 cancelled. No negative lifecycle durations were observed. | Analyse other statuses separately, and use lifecycle timestamps to investigate delays. |
| Payments | Orders can have multiple payment attempts, and payment records can be updated. | Distinguish actual successful payments from failed attempts and retries. |
| Promotions | 3,540 discount discrepancies under the provisional calculation rules; 125 promotional orders below the stated minimum subtotal. | Investigate the promotion rules and source data before concluding that discounts caused revenue leakage. |
| GPS | 79,241 pings produced 66,028 segments with approximately 64,680.55 km of observed distance. | Study delivery movement and delays, while remembering that observed distance is not road distance. |
| Shift coverage | Only 2,355 of 12,402 delivered orders (18.99%) matched a shift by courier and pickup time. Of those delivered orders, 2,786 had no shift on the pickup date and 7,261 were outside shift hours. | Investigate scheduling records and timestamps rather than measuring courier productivity from unreliable matches. |
| Compensation | Compensation was allocated to 12,383 of 12,402 eligible delivered orders; 19 remained unallocated. Total allocated cost was 291,888.00 in the source monetary units. | Support order-level cost reporting while explicitly showing the orders that could not be allocated a cost. |

The application-event data also provides a limited view of the customer funnel. I can analyse the sessions that were recorded, but not reliably measure every customer who dropped off if the relevant events are absent.

One takeaway was that a data discrepancy does not automatically mean a business process is broken. Sometimes it indicates that I need additional context, a better business rule, or a conversation with the source owner.

The profiling queries are available in [data_profiling.sql](snowflake/sql/data_profiling.sql).

## Infrastructure and security

I used [Terraform](infra) to define the AWS and Snowflake infrastructure, including the S3 data lake, warehouse objects, roles and service users. The Terraform state is stored remotely in an encrypted S3 backend with locking. Provisioning and reconciliation of existing resources into Terraform state have been completed.

Instead of giving Airflow and dbt the same broad Snowflake access, I separated their responsibilities:

- `CDE_AIRFLOW_LOADER_ROLE` handles loading data into the raw layer.
- `CDE_DBT_TRANSFORMER_ROLE` reads the source data and builds and tests the analytical models.

I used separate service users and RSA key pairs for these two workloads. I also retrieved database credentials from AWS SSM Parameter Store, mounted the Google service account credentials and dbt profile at runtime, and stored Docker Hub credentials as GitHub Actions secrets.

The application image does not need to include the private keys, source credentials or source data.

There are still security improvements I would make in a production deployment. The Snowflake stages currently use configured AWS credentials rather than a role-based storage integration, and the PyAirbyte destination's session-token authentication was not validated. I would also move environment-specific settings out of the application scripts, rotate secrets and further isolate the runtime.

## Containerization and CI/CD

### Packaging the project with Docker

I extended the Airflow 3.3.2 Docker image to include the DAG, ingestion scripts, AWS CLI, dbt project and Snowflake SQL files.

One practical challenge was that installed Python packages for Airflow, dbt and PyAirbyte could have conflicting requirements. I created separate Python environments for dbt (`/opt/dbt-venv`) and PyAirbyte (`/opt/pyairbyte-venv`, using Python 3.12) rather than installing everything into Airflow's own environment. Dependency lock files help reproduce the installation.

Docker Compose runs the Airflow components with CeleryExecutor, Redis and PostgreSQL for Airflow metadata. PyAirbyte launches its connectors through the host Docker socket, and the connector state is retained in a persistent host directory.

This was convenient for my local setup, but exposing the Docker socket to the worker comes with significant privileges. I would isolate connector execution more carefully in a production environment.

### Automating checks and image publishing

I configured [GitHub Actions](.github/workflows/ci-cd.yml) to automate code validation and application image publishing:

1. Run Ruff to check Python code.
2. Build and inspect the Docker image.
3. Run [smoke tests](tests/smoke/validate_docker_image.sh) to check dependencies, packaged files and Airflow DAG parsing.
4. After successful checks on a push to `main`, publish the validated image to Docker Hub with both its commit SHA and `latest` tag.

Checks also run on feature branch pushes and pull requests targeting `main`, without publishing an image. This allows me to catch errors before changes are merged into the main branch.

![Successful main-branch CI/CD workflow](images/cicd_main_branch_success.png)

The image is available at [litaoge/cdebite-data-platform](https://hub.docker.com/r/litaoge/cdebite-data-platform) on Docker Hub.

A commit-specific tag makes it possible to identify exactly which code version an image contains. The workflow automates delivery of that image; it does not automatically deploy it to a hosted production Airflow cluster.

## Repository structure

```text
CDE-Bite-Data-Platform/
├── .github/workflows/
│   └── ci-cd.yml
├── airflow/
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   ├── requirements.txt
│   ├── requirements-pyairbyte.lock
│   └── dags/
│       ├── dag_cdebite_pipeline.py
│       └── include/
│           ├── ingest_supabase.py
│           ├── ingest_google_sheets.py
│           ├── ingest_clickstream.sh
│           ├── detect_data_changes.py
│           └── source_config.py
├── dbt_cdebite/
│   ├── dbt_project.yml
│   ├── requirements.txt
│   ├── requirements.lock
│   ├── macros/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   │       ├── dimensions/
│   │       └── facts/
│   └── tests/
├── infra/
│   ├── .env.example
│   ├── backend.tf
│   ├── providers.tf
│   ├── data-lake.tf
│   ├── database.tf
│   ├── Warehouse.tf
│   ├── security.tf
│   ├── snowflake_user.tf
│   └── variables.tf
├── snowflake/sql/
│   ├── ddl.sql
│   ├── data_profiling.sql
│   └── loading/
│       ├── supabase/
│       ├── google_sheets/
│       └── clickstream/
├── tests/smoke/
│   └── validate_docker_image.sh
├── images/
│   └── dbt/
├── .dockerignore
├── .gitignore
├── ruff.toml
└── README.md
```

## How to reproduce the project

The Docker image contains the application and its dependencies. It does not contain the private source data, cloud accounts, credentials or saved ingestion state.

The instructions below explain how to set up an equivalent environment. Some configuration is specific to my capstone account, so please replace it with your own values. A completely fresh-account deployment has not been independently tested.

### 1. What you need

- A Linux x86-64 host, Docker Engine and Docker Compose v2 (the Dockerfile installs the x86-64 AWS CLI).
- Git, Terraform and AWS CLI.
- Authorized AWS access to the source S3 bucket, SSM parameter and your own destination and state buckets.
- A Snowflake account with permissions to create the infrastructure and separate loader and dbt identities.
- Four private Google Sheets with equivalent columns and a Google service account with Sheets API access.
- SMTP credentials for Airflow notifications.
- A Docker Hub account if you intend to publish from your own fork.

### 2. Clone the repository

```bash
git clone https://github.com/Imma-Oge/CDE-Bite-Data-Platform.git
cd CDE-Bite-Data-Platform
```

Before building the image, review the environment-specific settings in these files:

- `airflow/dags/include/source_config.py`
- `airflow/dags/include/ingest_supabase.py`
- `airflow/dags/include/ingest_google_sheets.py`
- `airflow/dags/include/detect_data_changes.py`
- Terraform stage definitions and the Airflow DAG.

Replace the bucket names, regions, spreadsheet IDs, source schema and notification address as needed. Keep your S3 paths, Snowflake stages, loading SQL and dbt source definitions consistent. If you modify the packaged code, rebuild the Docker image.

### 3. Set up the cloud infrastructure

Configure AWS access on your host. The capstone source is in `eu-central-1`; my destination lake and Terraform state backend use `us-east-2`.

Create your own authorized S3 bucket for Terraform state before initializing Terraform. Update [backend.tf](infra/backend.tf) with your bucket details, and enable encryption, versioning and restrictive permissions.

```bash
cd infra
cp .env.example .env
# Configure the placeholder variables in .env locally.
# Review variables.tf and all *.tf files for environment-specific values.
set -a
source .env
set +a
terraform init
terraform validate
terraform plan
# After reviewing the plan, apply only in your authorized environment.
# terraform apply
cd ..
```

Fill in the placeholders in `infra/.env` before sourcing it. Review the Terraform plan before running `terraform apply` in an authorized environment. If you already have resources, import and reconcile them with Terraform first rather than attempting to recreate or delete them.

Do not commit credentials, state files, or plans containing sensitive values.

### 4. Configure source credentials and dbt

- Copy the operational trackers into a private Google account, enable the Google Sheets API, and share the spreadsheets with your service account. Update the spreadsheet IDs in `source_config.py`.
- Configure the PostgreSQL SSM parameter (originally `/production/supabase/database/credentials`) as encrypted JSON with `host`, `port`, `database_name`, `username` and `password`.
- Generate Snowflake key pairs for the Airflow loader and dbt service users, and register their corresponding public keys in Snowflake.

Create the local directories needed by the worker:

```bash
mkdir -p ~/.google/cdebyte ~/.snowflake/cdebyte/dbt
mkdir -p ~/.local/share/cdebite/pyairbyte/{tmp,project,logs,state}
mkdir -p airflow/{logs,config}
```

Store the files at the following paths:

| File | Location |
| --- | --- |
| Google service account JSON | `~/.google/cdebyte/service_account.json` |
| dbt encrypted private key | `~/.snowflake/cdebyte/dbt/cde_dbt_rsa_key.p8` |
| AWS credentials and configuration | `~/.aws/credentials` and `~/.aws/config` |
| dbt profile | `dbt_cdebite/profiles.yml` |

Ensure the worker can read its mounted files, but keep them private and outside version control.

Create the local dbt profile using your own account and service-user values:

```yaml
dbt_cdebite:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: "<organization-account>"
      user: "<dbt-service-user>"
      role: CDE_DBT_TRANSFORMER_ROLE
      database: CDEBYTE
      warehouse: CDEBYTE_WH
      schema: STAGING
      threads: 4
      private_key_path: /opt/dbt-secrets/cde_dbt_rsa_key.p8
      private_key_passphrase: "{{ env_var('DBT_ENV_SECRET_PRIVATE_KEY_PASSPHRASE') }}"
```

The dbt schema naming macro controls the layer names. Confirm the schemas match your Snowflake grants and model configuration.

### 5. Configure and start Airflow

Create a private `airflow/.env` file. Replace the placeholders below with your own values.

```dotenv
AIRFLOW_IMAGE_NAME=cdebite-data-platform:1.0.0
AIRFLOW_UID=<your-linux-uid>
DOCKER_GID=<docker-socket-group-id>
FERNET_KEY=<generated-fernet-key>
AIRFLOW__API_AUTH__JWT_SECRET=<strong-random-secret>
_AIRFLOW_WWW_USER_USERNAME=<local-admin-name>
_AIRFLOW_WWW_USER_PASSWORD=<strong-local-admin-password>
DBT_ENV_SECRET_PRIVATE_KEY_PASSPHRASE=<dbt-key-passphrase>
CLICKSTREAM_SOURCE_URI=s3://<authorized-source-bucket>/<source-prefix>/
CLICKSTREAM_DESTINATION_URI=s3://<your-data-lake-bucket>/raw/clickstream/
CLICKSTREAM_SOURCE_REGION=eu-central-1
CLICKSTREAM_DESTINATION_REGION=us-east-2
```

Use `id -u` to get your Linux user ID and `stat -c '%g' /var/run/docker.sock` to get the Docker socket group ID. Generate a valid Fernet key and strong JWT secret. The Compose runtime is intended for local development, so do not expose the Airflow UI publicly.

Build the image from the repository root and start the Airflow services:

```bash
docker build -f airflow/Dockerfile -t cdebite-data-platform:1.0.0 .
cd airflow
docker compose config --quiet
docker compose up airflow-init
docker compose up -d
docker compose ps
```

If the published application image already matches your configuration, you can pull a specific tag instead:

```bash
docker pull litaoge/cdebite-data-platform:<commit-sha>
```

Set `AIRFLOW_IMAGE_NAME` to that tag and use `docker compose up -d --no-build`. For a customized environment, rebuilding locally is usually necessary.

Open Airflow at **http://localhost:8081** and configure these connections:

| Connection ID | Configuration |
| --- | --- |
| `snowflake_conn` | Your Snowflake account, loader user, private-key authentication, `CDEBYTE_WH`, `CDEBYTE`, `RAW`, and `CDE_AIRFLOW_LOADER_ROLE`. Supply the key and passphrase securely through the supported connection fields. |
| `smtp_cdebite` | SMTP server, port, TLS and authentication details. |

The worker already mounts the dbt key, not the separate Airflow key. If using a file-based Snowflake loader key, add a read-only mount for it and use its container path in the connection.

### 6. Initialize the raw data

The DAG loads existing raw tables; it does not create everything from scratch. For the first setup, ingest representative files into your own new raw lake so Snowflake can infer their schemas.

From the Airflow directory, when the worker and credentials are ready:

```bash
docker compose exec airflow-worker \
  /opt/pyairbyte-venv/bin/python \
  /opt/airflow/dags/include/ingest_supabase.py --target raw

docker compose exec airflow-worker \
  /opt/pyairbyte-venv/bin/python \
  /opt/airflow/dags/include/ingest_google_sheets.py --target raw

docker compose exec airflow-worker \
  bash /opt/airflow/dags/include/ingest_clickstream.sh
```

Check that the data is going to your own S3 bucket. The PyAirbyte scripts support a separate `--target test` prefix for testing, but that prefix does not automatically populate your raw stages.

In Snowflake, using an authorized setup role:

1. Verify the database, warehouse, schemas, Parquet format, external stages and role grants.
2. Run `LIST @CDEBYTE.RAW.SUPABASE_STAGE;`, and repeat for Google Sheets and clickstream stages to confirm Snowflake can see the files.
3. Review and execute [ddl.sql](snowflake/sql/ddl.sql) to create the 12 raw tables from representative files.
4. Check column names, types and the metadata columns expected by each loader. The original DDL is not a complete standalone migration because metadata and casing were adjusted during development.

For example, the following statements add missing metadata fields to the orders table:

```sql
ALTER TABLE CDEBYTE.RAW.SUPABASE_ORDERS
  ADD COLUMN IF NOT EXISTS _SOURCE_FILENAME VARCHAR;
ALTER TABLE CDEBYTE.RAW.SUPABASE_ORDERS
  ADD COLUMN IF NOT EXISTS _SOURCE_FILE_ROW_NUMBER NUMBER;
ALTER TABLE CDEBYTE.RAW.SUPABASE_ORDERS
  ADD COLUMN IF NOT EXISTS _SOURCE_FILE_CONTENT_KEY VARCHAR;
ALTER TABLE CDEBYTE.RAW.SUPABASE_ORDERS
  ADD COLUMN IF NOT EXISTS _SOURCE_FILE_LAST_MODIFIED TIMESTAMP_NTZ;
ALTER TABLE CDEBYTE.RAW.SUPABASE_ORDERS
  ADD COLUMN IF NOT EXISTS _WAREHOUSE_SCAN_STARTED_AT TIMESTAMP_LTZ;
```

Repeat as required by the other loading scripts after checking `DESCRIBE TABLE`. Do not recreate an existing table without reviewing the impact.

### 7. Run and validate the pipeline

Confirm dbt can connect to Snowflake:

```bash
docker compose exec airflow-worker bash -lc \
  'cd /opt/dbt_cdebite && /opt/dbt-venv/bin/dbt debug'
```

Check the Airflow Snowflake and SMTP connections, DAG import errors and permissions on the persistent PyAirbyte directory.

Then in Airflow:

1. Unpause `cdebite_end_to_end_pipeline` and trigger a manual run.
2. Check that ingestion, data change detection, raw loading and the three dbt build stages all complete.
3. Verify that the processing baseline is saved and the success notification is delivered.
4. Check row counts and sample results in Snowflake.
5. Run the pipeline again without changing source data. Confirm that the no-new-data branch skips unnecessary Snowflake and dbt tasks.
6. Introduce a controlled change in an authorized test source and check that the full processing branch runs and updates the relevant data.

Keep the connector checkpoint and processing baseline when restarting containers. If you need a historical replay, plan the reset of extraction state, lake files and warehouse load history together in an isolated environment.

To stop the local services while retaining the metadata volumes:

```bash
docker compose down
```

### 8. Run the CI checks locally

From the repository root:

```bash
python -m pip install ruff==0.17.8
ruff check --config ruff.toml airflow/

docker build -f airflow/Dockerfile -t cdebite-data-platform:ci .
docker run --rm --entrypoint bash \
  -v "$(pwd)/tests/smoke/validate_docker_image.sh:/tmp/validate_docker_image.sh:ro" \
  cdebite-data-platform:ci /tmp/validate_docker_image.sh
```

If publishing from your own fork, update the Docker Hub repository name in the workflow and add `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` as GitHub Actions secrets. Configure the appropriate branch protection and pull request checks.

These checks validate the packaged application without exposing live source or warehouse credentials. Run the configured Airflow pipeline separately to validate actual connectivity and data processing.

## Project requirements

I used the capstone brief to guide the scope of the project.

| Requirement | Implementation | Status |
| --- | --- | --- |
| Data extraction and raw Parquet storage | 12 datasets from PostgreSQL, Google Sheets and S3 | Complete |
| Load metadata | Airbyte and Snowflake file/extraction metadata | Complete |
| Central cloud warehouse | Snowflake external stages and raw tables | Complete |
| Data transformation and modelling | dbt staging, intermediate and five facts/five dimensions | Complete |
| Airflow orchestration, incremental processing and idempotency | One pipeline, persisted checkpoints and conditional downstream processing | Complete, within the stated idempotency limitations |
| Retries and failure alerting | Automatic retries and SMTP notifications | Complete |
| Containerization | Application image published to Docker Hub | Complete |
| CI/CD | Ruff, image build, smoke tests and automated registry publishing on main | Complete |
| Infrastructure as code and remote state | Terraform provisioning and state reconciliation; encrypted S3 backend with locking | Complete |
| Documentation and setup instructions | Architecture, code structure, rationale and reproduction guide | Complete |
| Optional business insights | Profiling findings and recommendations | Included |

## What I learned and what I would improve

This project helped me see how each part of a data platform depends on the others. I learned that:

- Choosing an ingestion strategy starts with understanding how the source records change.
- A successful extraction does not mean an analytical pipeline has succeeded.
- Correct business grain and joins matter as much as writing SQL that runs successfully.
- Data profiling can reveal gaps in business processes and assumptions that cannot be solved by transformation logic alone.
- Containerization and CI checks help capture the environment needed to run a project, but they do not replace live integration testing.

The pipeline runs end to end in my configured capstone environment. There are still several things I would improve before operating it at production scale:

- Separate development and production environments, and deploy Airflow to a managed or hardened runtime.
- Move connector state and the processing baseline from local persistent storage to a durable, shared storage mechanism with recovery procedures.
- Explore CDC or delete-aware snapshots where source deletions and changes need stronger guarantees; optimize the fingerprint checks as data volumes increase.
- Automate the raw schema initialization and metadata migrations.
- Use role-based storage access, centralized runtime configuration and stronger secret management.
- Expand CI to cover business logic, data changes, recovery, SQL and Terraform validation.
- Investigate promotion discrepancies and courier shift coverage with the business before making assumptions about their causes.

I consider this project a foundation for understanding how data engineering components fit together and how engineering choices affect the quality and usability of the final data.

## Author

[Immaculate Okoro](https://github.com/Imma-Oge) — Core Data Engineers Cohort 3.

## License

This repository is available under the [MIT License](LICENSE). The source data and credentials are private and require separate authorization.
