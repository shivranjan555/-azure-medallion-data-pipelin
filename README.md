<div align="center">

# End-to-End Azure Data Engineering Pipeline

### Metadata-Driven Multi-Source Ingestion & Medallion Lakehouse Architecture

[![Azure Data Factory](https://img.shields.io/badge/Azure_Data_Factory-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/data-factory)
[![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://azure.microsoft.com/en-us/products/databricks)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io/)
[![Azure Data Lake Storage Gen2](https://img.shields.io/badge/ADLS_Gen2-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/storage/data-lake-storage)
[![Azure SQL Database](https://img.shields.io/badge/Azure_SQL_Database-0078D4?style=for-the-badge&logo=microsoftsqlserver&logoColor=white)](https://azure.microsoft.com/en-us/products/azure-sql/database)
[![Azure Key Vault](https://img.shields.io/badge/Azure_Key_Vault-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/key-vault)
[![Azure Logic Apps](https://img.shields.io/badge/Azure_Logic_Apps-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/logic-apps)
[![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)

*A production-grade, metadata-driven data engineering platform on Microsoft Azure that ingests heterogeneous data from PostgreSQL, REST APIs, and batch files into a Medallion Lakehouse (Bronze, Silver, Gold), serves curated dimensional models in Azure SQL Database, and automates stakeholder email reporting via Azure Logic Apps.*

[Overview](#overview) · [System Design](#system-design--architecture) · [Medallion Lakehouse](#medallion-lakehouse-deep-dive) · [Pipeline Gallery](#pipeline--infrastructure-gallery) · [Security](#security--governance-design) · [Repository Structure](#repository-structure) · [Setup Guide](#deployment--execution-guide)

</div>

---

## Overview

Modern analytics teams deal with fragmented operational systems—relational databases behind private networks, nested JSON REST APIs, flat CSV extracts, legacy `.sql` dumps, and Excel distribution lists. This project implements a unified, **metadata-driven ETL/ELT pipeline** on Microsoft Azure that brings all of these sources together under a single orchestrated workflow.

### Key Capabilities

- **Dynamic RDBMS Discovery & Ingestion**: Automatically queries `information_schema.tables` in PostgreSQL via a **Self-Hosted Integration Runtime (SHIR)** and ingests every discovered table in `public` schema into the Bronze layer.
- **Secure REST API Ingestion**: Fetches live flight telemetry from the **AviationStack API** (`/v1/flights`) with pagination support (`RFC 5988`) while pulling the API key dynamically at runtime from **Azure Key Vault** using Managed Identity.
- **Metadata-Driven Databricks Orchestration**: Reads transformation stage definitions (`Raw_to_silver`, `Silver_to_gold`) from a central configuration file (`utilies/spark_paths.json`) and dispatches parameterized **Azure Databricks** notebooks.
- **Medallion Architecture (`Bronze -> Silver -> Gold`)**: Standardizes semi-structured JSON, CSV, and SQL script sources into ACID-compliant **Delta Lake** tables, enriched and deduplicated with **Unity Catalog** `MERGE INTO` operations.
- **Idempotent Serving & Automated Alerting**: Upserts curated dimensional tables (`dbo.dim_flight`, `dbo.dim_airport`) and recipient metadata (`dbo.email_send`) into **Azure SQL Database**, then triggers an **Azure Logic App** webhook to query results, build a CSV report, and email stakeholders.

---

## System Design & Architecture

### High-Level Cloud Architecture

![End-to-End Azure Data Engineering System Architecture](assets/system-architecture.png)

---

### End-to-End Pipeline Control & Data Flow

The master orchestration pipeline (`master-pipeline`) is scheduled via `trigger1` (daily recurrence in India Standard Time) and coordinates four sequential phases across **Azure Data Factory**, **ADLS Gen2**, **Azure Databricks**, **Azure SQL Database**, and **Azure Logic Apps**:

```mermaid
flowchart LR
    subgraph Sources["1. Data Sources"]
        PG["PostgreSQL (127.0.0.1:5432)"]
        API["AviationStack REST API (v1/flights)"]
        FILES["Batch Files (CSV, SQL, XLSX)"]
    end

    subgraph Security["Security & Config"]
        KV["Azure Key Vault (Secrets & Tokens)"]
        SPN["Service Principal (OAuth 2.0)"]
        CFG["ADLS utilies (spark_paths.json / Email_Send.xlsx)"]
    end

    subgraph Orchestration["2. Azure Data Factory (master-pipeline)"]
        TRG["Daily Schedule Trigger (trigger1)"] --> P1["RDBMS-pipeline (start-postgreSQL)"]
        P1 --> P2["API Pipeline (Aviationstack-api-pipeline)"]
        P2 --> LKP["Lookup1 (spark_paths.json)"]
        LKP --> FE["ForEach1 (pyspark notebook runner)"]
        FE --> P4["move data to sql"]
    end

    subgraph Lakehouse["3. Medallion Lakehouse (ADLS Gen2 + Databricks)"]
        BRZ["Bronze Layer (/bronzelayer)"]
        SLV["Silver Layer (/silverlayer Delta)"]
        GLD["Gold Layer (/goldlayer + Unity Catalog)"]
        BRZ -->|"Bronze To Silver-Layer.ipynb"| SLV
        SLV -->|"silver to gold-layer.ipynb (MERGE INTO)"| GLD
    end

    subgraph Serving["4. Serving & Automation"]
        SQL["Azure SQL Database (mySQLDB)"]
        LA["Azure Logic Apps (HTTP -> SQL -> CSV -> Email V4)"]
        USR["Stakeholders & BI Analytics"]
    end

    PG -->|"Self-Hosted IR"| P1
    API -->|"HTTPS GET"| P2
    KV -.->|"MSI / Secret Lookup"| P1
    KV -.->|"MSI / Secret Lookup"| P2
    KV -.->|"ADB Token & SQL Password"| Orchestration
    SPN -.->|"Mount OAuth"| Lakehouse
    CFG --> LKP
    CFG --> P4

    P1 -->|"Delimited Text"| BRZ
    P2 -->|"Raw JSON"| BRZ
    FILES --> BRZ
    FE -->|"Executes /myProject/master-pipeline"| Lakehouse
    GLD -->|"Parquet / Delta Export"| P4
    P4 -->|"Upsert dbo.dim_flight, dbo.dim_airport, dbo.email_send"| SQL
    P4 -->|"HTTP POST Webhook"| LA
    SQL -->|"Get rows & Execute SQL query"| LA
    LA -->|"Email Report"| USR
```

---

### Runtime Execution Sequence

```mermaid
sequenceDiagram
    autonumber
    participant TRG as ADF Trigger (trigger1)
    participant ADF as ADF master-pipeline
    participant KV as Azure Key Vault
    participant PG as PostgreSQL (via SHIR)
    participant API as AviationStack API
    participant ADLS as ADLS Gen2 (myazuresa)
    participant ADB as Azure Databricks
    participant SQL as Azure SQL (mySQLDB)
    participant LA as Azure Logic Apps

    TRG->>ADF: Trigger daily pipeline run
    ADF->>PG: Query information_schema.tables (public)
    PG-->>ADF: Return table list
    loop For each PostgreSQL table
        ADF->>PG: Copy table via Self-Hosted IR
        ADF->>ADLS: Write raw delimited text to bronzelayer/postgreSQL-raw/{date}/
    end

    ADF->>KV: Web Activity GET aviationstack-api-key (MSI)
    KV-->>ADF: Return API key (secureOutput: true)
    ADF->>API: GET /v1/flights?access_key=... (RFC5988 pagination)
    API-->>ADF: Flight JSON payload
    ADF->>ADLS: Write raw JSON to bronzelayer/Api-response-raw/{date}/

    ADF->>ADLS: Lookup1 reads utilies/spark_paths.json
    loop For each layer_path (Raw_to_silver, Silver_to_gold)
        ADF->>ADB: Trigger /myProject/master-pipeline(layer_path)
        ADB->>ADLS: Read Bronze -> Write cleaned Delta to Silver
        ADB->>ADLS: Read Silver -> MERGE into Unity Catalog Gold -> Export to Gold
    end

    ADF->>ADLS: Read Gold Parquet (flights2, airport) & utilies/Email_Send.xlsx
    ADF->>SQL: Upsert dbo.dim_flight, dbo.dim_airport, dbo.email_send
    ADF->>LA: HTTP POST webhook (trigger send email)
    LA->>SQL: Get recipient rows & execute reporting query
    LA->>LA: Convert query output to CSV table
    LA-->>LA: Send email notification (V4) to stakeholders
```

---

## Tech Stack & Azure Services

| Architecture Layer | Technology / Service | Project Resource / Artifact | Role in Pipeline |
| :--- | :--- | :--- | :--- |
| **Orchestration** | **Azure Data Factory** | `ingest-postgreSQL` (`centralindia`) | Coordinates ingestion, Databricks execution, SQL loads, and alerting |
| **Hybrid Connectivity** | **Self-Hosted Integration Runtime** | `integrationRuntimeForPostgreSQL` | Securely bridges local/on-prem PostgreSQL (`127.0.0.1:5432`) to Azure |
| **Storage (Lakehouse)** | **Azure Data Lake Storage Gen2** | `myazuresa.dfs.core.windows.net` | Stores `bronzelayer`, `silverlayer`, `goldlayer`, and `utilies` containers |
| **Compute & Processing** | **Azure Databricks (PySpark + Delta)** | `ADB/notebooks/*.ipynb` | Performs schema enforcement, JSON flattening, SQL execution, and `MERGE` |
| **Catalog & Governance** | **Databricks Unity Catalog** | `` `goldlayer-myproject`.goldlayerDB `` | Manages Delta Gold tables (`DIM_Flight`, `DIM_Airport`) with partitioning |
| **Serving Warehouse** | **Azure SQL Database** | `mysqlserver123123.database.windows.net` (`mySQLDB`) | Hosts analytical serving tables (`dbo.dim_flight`, `dbo.dim_airport`, `dbo.email_send`) |
| **Secrets Management** | **Azure Key Vault** | `postgressql.vault.azure.net` & `ADBsecrets123.vault.azure.net` | Centralizes API keys, DB passwords, Service Principal creds, and ADB tokens |
| **Workflow & Alerting** | **Azure Logic Apps** | `Logicapp/LogicApp/` | Listens for ADF HTTP webhook, queries Azure SQL, builds CSV, sends email |

---

## Medallion Lakehouse Deep Dive

All three storage containers (`bronzelayer`, `silverlayer`, `goldlayer`) are mounted in Azure Databricks via OAuth 2.0 Service Principal authentication in [`mount Data Lake.ipynb`](ADB/notebooks/mount%20Data%20Lake.ipynb) at `/mnt/bronzelayer`, `/mnt/silverlayer`, and `/mnt/goldlayer`.

### 1. Bronze Layer (`bronzelayer` — Raw Ingestion Zone)

Stores immutable raw payloads exactly as received from upstream systems:

| Source System | ADF Pipeline / Dataset | Target Path in `bronzelayer` | Format |
| :--- | :--- | :--- | :--- |
| **PostgreSQL (`public.*`)** | `start-postgreSQL` -> `ingest-postgreSQL-pipeline` | `postgreSQL-raw/{yyyy-MM-dd}/postgresOutput_*.txt` | Delimited Text (`,` / `\"`) |
| **AviationStack REST API** | `Aviationstack-api-pipeline` (`apiinputdataset` -> `apioutput`) | `Api-response-raw/{yyyy-MM-dd}/JSON-{timestamp}` | Nested JSON |
| **Flights Dataset** | Batch landing | `sampleDatasets/flights2/` | CSV |
| **Airport Dataset** | Batch landing | `sampleDatasets/airport/` | CSV |
| **Cancellation Lookup** | Batch landing | `sampleDatasets/cancellation/` | Raw `.sql` script |
| **Unique Carriers Lookup** | Batch landing | `sampleDatasets/uniqueCarriers/` | Raw `.sql` script |

---

### 2. Silver Layer (`silverlayer` — Cleansed & Conformed Delta Tables)

Processed by [`Bronze To Silver-Layer.ipynb`](ADB/notebooks/Bronze%20To%20Silver-Layer.ipynb) (invoked via [`master-pipeline.ipynb`](ADB/notebooks/master-pipeline.ipynb) when `layer_path = "Raw_to_silver"`):

- **Flights (`flights2`)**: Reads raw CSV with schema inference and header parsing, then writes as ACID **Delta** format to `/mnt/silverlayer/sampleDatasets/flights2/`.
- **Airports (`airport`)**: Parses the composite `Description` field (`"City, State: Airport Name"`) using `pyspark.sql.functions.split()` into dedicated `City`, `State`, and `name` columns and writes date-partitioned Delta files.
- **AviationStack API JSON (`Api-response-raw`)**:
  - Enforces an explicit PySpark `StructType` schema (`pagination`, `data[]` including nested `departure`, `arrival`, `airline`, `flight`, and `codeshared` structs).
  - Applies `explode(col("data"))` to normalize one flight record per row.
  - Flattens 35+ nested attributes, splits IANA timezone strings (`Region/City`), cleans ISO offset suffixes (`+00:00`) on scheduled/estimated/actual timestamps, and casts numeric delays and flight numbers to `integer`.
- **PostgreSQL Ratings (`postgreSQL-raw`)**: Casts `movieId` (`string`), `num_ratings` (`integer`), `avg_rating` (`double`), and `std_rating` (`double`) into Delta format.
- **SQL Script Datasets (`cancellation`, `uniqueCarriers`)**: Reads raw `.sql` files from ADLS, strips quotes, splits statements by `;`, executes DDL/DML via `spark.sql()`, and writes the resulting `Cancellation` and `UNIQUE_CARRIERS` tables to Silver Delta storage.

---

### 3. Gold Layer (`goldlayer` & Unity Catalog — Curated Dimensional Model)

Processed by [`silver to gold-layer.ipynb`](ADB/notebooks/silver%20to%20gold-layer.ipynb) (invoked when `layer_path = "Silver_to_gold"`):

- **Date Key Derivation**: Constructs a standardized `Date` (`yyyyMMdd` -> `DATE`) from `Year`, `Month`, and `DayofMonth` using zero-padding (`lpad`), dropping redundant calendar columns.
- **Unity Catalog Delta Tables** (inside `` `goldlayer-myproject`.goldlayerDB ``):
  - **`goldlayerDB.DIM_Flight`** — Partitioned by `YEAR(Date)`, deduplicated via `MERGE INTO` on `(Date, FlightNum, UniqueCarrier)`.
  - **`goldlayerDB.DIM_Airport`** — Partitioned by `City`, deduplicated via `MERGE INTO` on `(code, airport_name, city)`.
- **ADLS Export for Downstream Copy**: Exports `DIM_Flight` and `DIM_Airport` to `/mnt/goldlayer/sampleDatasets/flights2/` and `/mnt/goldlayer/sampleDatasets/airport/` for ADF ingestion into Azure SQL Database.

---

### 4. Serving Layer (`Azure SQL Database`) & Automated Email Reporting (`Azure Logic Apps`)

1. **Azure SQL Upsert (`move data to sql`)**:
   - Upserts Gold `flights2` Parquet files into `dbo.dim_flight` (upsert key: `Date`).
   - Upserts Gold `airport` Parquet files into `dbo.dim_airport` (upsert key: `code`, with explicit column mapping for `code`, `description`, `city`, `state`, `airport_name`).
   - Reads recipient configuration from `utilies/Email_Send.xlsx` (`Email_Sheet`) and upserts into `dbo.email_send` (upsert key: `Email_ID`).
2. **Event-Driven Notification (`trigger send email` -> Azure Logic App)**:
   - Sends an `HTTP POST` request to the Logic App webhook once `sendemail` succeeds.
   - The Logic App fetches recipients via `Get rows (V2)`, runs `Execute a SQL query (V2)` inside a `For each` loop, formats the result via `Create CSV table`, and dispatches the report via `Send email (V4)`.

---

## Pipeline & Infrastructure Gallery

### Master Orchestration Pipeline (`master-pipeline`)
Coordinates RDBMS ingestion, REST API ingestion, metadata lookup (`spark_paths.json`), sequential Databricks execution, and Azure SQL loading.

![Master Pipeline Design](ADF/Designs/master-pipeline.png)

---

### Dynamic PostgreSQL Ingestion (`start-postgreSQL` & `ingest-postgreSQL-pipeline`)
Discovers all `public` tables in PostgreSQL via `Lookupdemo` -> `ForEachdemo` -> `Filter1`, then executes parameterized `Copy data` for each table.

| Dynamic Table Discovery (`start-postgreSQL`) | Parameterized Table Copy (`ingest-postgreSQL-pipeline`) |
| :---: | :---: |
| ![Start PostgreSQL Pipeline](ADF/Designs/start-postgreSQL.png) | ![Ingest PostgreSQL Pipeline](ADF/Designs/ingesst-postgreSQL-pipeline.png) |

---

### AviationStack API Ingestion & Databricks Runner
Securely fetches the API key from Azure Key Vault via Managed Identity before calling the AviationStack REST API, and triggers Databricks notebooks via `allNotebooks`.

| API Pipeline (`Aviationstack-api-pipeline`) | Databricks Runner (`pyspark`) |
| :---: | :---: |
| ![AviationStack API Pipeline](ADF/Designs/Aviationstack-api-pipeline.png) | ![PySpark Pipeline](ADF/Designs/pyspark.png) |

---

### Serving Layer Load (`move data to sql`) & Automated Alerting (`Azure Logic App`)
Loads Gold dimensional tables and email recipient lists into Azure SQL Database, then triggers the Logic App notification workflow.

| Azure SQL Upsert Pipeline (`move data to sql`) | Logic App Email Workflow (`logicapp.png`) |
| :---: | :---: |
| ![Move Data to SQL Pipeline](ADF/Designs/move%20data%20to%20sql.png) | ![Azure Logic App Workflow](Logicapp/LogicApp/logicapp.png) |

---

### Azure Data Lake Storage Gen2 (`myazuresa`) Containers
Dedicated containers separating Medallion zones (`bronzelayer`, `silverlayer`, `goldlayer`) and pipeline configuration (`utilies`), plus diagnostic `$logs`.

![ADLS Gen2 Containers](Data%20Lake/Storage/storage.png)

---

## Security & Governance Design

| Security Control | Implementation Details |
| :--- | :--- |
| **Managed Identity (MSI)** | `ingest-postgreSQL` ADF uses a System-Assigned Managed Identity to authenticate with Azure Key Vault (`https://vault.azure.net`). |
| **Zero Hardcoded Credentials** | API keys (`aviationstack-api-key`), PostgreSQL passwords (`postgreSQLpassword`), Databricks PAT (`ADBaccesstoken`), and SQL credentials (`mysqldb`) are resolved dynamically from Key Vault (`postgressql.vault.azure.net` & `ADBsecrets123.vault.azure.net`). |
| **Protected Activity Outputs** | `get-api-key-from-key-vault` enforces `"secureOutput": true` so secret values are masked in ADF monitor logs. |
| **OAuth 2.0 Service Principal** | Databricks accesses ADLS Gen2 using `ClientCredsTokenProvider` backed by Databricks Secret Scope `viswa-ADB-secret123` (`ClientID`, `ClientSecret`, `TenantID`). |
| **Private / Local DB Tunneling** | Local PostgreSQL (`127.0.0.1:5432`) is accessed exclusively through the **Self-Hosted Integration Runtime** (`integrationRuntimeForPostgreSQL`) with SSL enabled (`sslMode: 2`). |

---

## Repository Structure

```text
├── README.md
├── assets/
│   └── system-architecture.png                 # High-level cloud system architecture diagram
├── ADB/
│   └── notebooks/
│       ├── mount Data Lake.ipynb               # OAuth 2.0 Service Principal ADLS Gen2 mounts
│       ├── master-pipeline.ipynb               # Widget-driven notebook dispatcher (Raw_to_silver / Silver_to_gold)
│       ├── Bronze To Silver-Layer.ipynb        # Schema validation, JSON explosion, SQL parsing -> Delta
│       └── silver to gold-layer.ipynb          # Unity Catalog DDL & MERGE INTO deduplication -> Gold
├── ADF/
│   ├── Designs/                                # ADF Studio pipeline screenshots & exported ARM templates
│   │   ├── master-pipeline.png
│   │   ├── start-postgreSQL.png
│   │   ├── ingesst-postgreSQL-pipeline.png
│   │   ├── Aviationstack-api-pipeline.png
│   │   ├── pyspark.png
│   │   ├── move data to sql.png
│   │   └── templates.zip
│   ├── dataset/                                # 12 ADF datasets (REST, ADLS JSON/Parquet/Excel, PostgreSQL, Azure SQL)
│   ├── factory/
│   │   └── ingest-postgreSQL.json              # ADF instance definition (Central India, System-Assigned MSI)
│   ├── integrationRuntime/
│   │   └── integrationRuntimeForPostgreSQL.json# Self-Hosted Integration Runtime definition
│   ├── linkedService/                          # 8 Linked Services (Key Vault, ADLS Gen2, ADB, SQL, PostgreSQL, API)
│   ├── pipeline/                               # 6 ADF pipelines (master, PostgreSQL, API, PySpark, SQL load)
│   └── trigger/
│       └── trigger1.json                       # Daily schedule trigger (18:43 IST)
├── Data Lake/
│   └── Storage/
│       ├── storage.png                         # ADLS Gen2 container layout screenshot
│       └── ExportedTemplate-Resource-grp.zip   # Storage ARM deployment template
└── Logicapp/
    └── LogicApp/
        ├── logicapp.png                        # Logic App designer workflow screenshot
        └── ExportedTemplate-Resource-grp.zip   # Logic App ARM deployment template
```

---

## Deployment & Execution Guide

### Prerequisites

- **Microsoft Azure Subscription** with permissions to provision Resource Groups, ADLS Gen2, Azure Data Factory, Azure Databricks, Azure SQL Database, Azure Key Vault, and Azure Logic Apps.
- **AviationStack API Account** (for live flight ingestion).
- **Local / On-Prem PostgreSQL Instance** with the ADF **Self-Hosted Integration Runtime** agent installed if ingesting from an internal network.

### Setup Steps

1. **Provision Infrastructure**
   - Deploy the Storage Account (`myazuresa`) and Logic App using the exported ARM templates in [`Data Lake/Storage/`](Data%20Lake/Storage/ExportedTemplate-Resource-grp.zip) and [`Logicapp/LogicApp/`](Logicapp/LogicApp/ExportedTemplate-Resource-grp.zip), or import the ADF ARM package from [`ADF/Designs/templates.zip`](ADF/Designs/templates.zip).
   - Create containers in ADLS Gen2: `bronzelayer`, `silverlayer`, `goldlayer`, and `utilies`.

2. **Configure Azure Key Vault & Databricks Secret Scope**
   - Store the following secrets in your Key Vault(s): `aviationstack-api-key`, `postgreSQLpassword`, `ADBaccesstoken`, `mysqldb`, `ClientID`, `ClientSecret`, and `TenantID`.
   - Grant the ADF Managed Identity `Get` / `List` secret permissions in Key Vault access policies (or RBAC `Key Vault Secrets User`).
   - Create a Databricks secret scope (`viswa-ADB-secret123`) backed by Azure Key Vault.

3. **Upload Utility Metadata & Mount Storage**
   - Upload `spark_paths.json` (containing `{"activities": ["Raw_to_silver", "Silver_to_gold"]}`) and `Email_Send.xlsx` (sheet `Email_Sheet` with columns `type`, `Email_ID`) into the `utilies` container.
   - Import notebooks from [`ADB/notebooks/`](ADB/notebooks/) into `/Workspace/myProject/Jobs/` and run [`mount Data Lake.ipynb`](ADB/notebooks/mount%20Data%20Lake.ipynb) once to establish `/mnt/bronzelayer`, `/mnt/silverlayer`, and `/mnt/goldlayer`.

4. **Update Environment Endpoints & Run**
   - Update linked service URLs (`ADB` workspace domain, `Key Vault` base URLs, `ADLS` endpoint, `Azure SQL` server), `Parquet1` source folder path if reading directly from `/mnt/goldlayer/sampleDatasets/`, and the Logic App HTTP trigger URL in [`move data to sql.json`](ADF/pipeline/move%20data%20to%20sql.json).
   - Start `trigger1` (currently `"runtimeState": "Stopped"`) or manually trigger `master-pipeline` from Azure Data Factory Studio.

---

<div align="center">

**Built with Microsoft Azure · Apache Spark · Delta Lake**

</div>
