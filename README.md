# 🏥 CareSync | Azure Healthcare Data Engineering

**An end-to-end, metadata-driven data engineering project using Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark and SQL.**

![Azure](https://img.shields.io/badge/Cloud-Microsoft%20Azure-0078D4?style=flat-square)
![ADF](https://img.shields.io/badge/Orchestration-Azure%20Data%20Factory-0078D4?style=flat-square)
![Databricks](https://img.shields.io/badge/Processing-Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Apache%20Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8?style=flat-square)
![SQL](https://img.shields.io/badge/Database-SQL%20Server-CC2927?style=flat-square)

---

## 📌 Project Overview

CareSync is a healthcare-domain data engineering portfolio project designed to demonstrate how data from an on-premises SQL Server database and CSV files can be integrated into a centralized Azure lakehouse.

The core objective is to build a reusable ETL framework in which source configuration, load strategy and execution status are driven by metadata rather than separate hard-coded pipelines for every table. The architecture follows a Landing → Bronze → Silver → Gold pattern, with audit logging and email reporting.

### Key capabilities

- Ingestion from on-premises SQL Server and CSV files using Self-hosted Integration Runtime (SHIR).
- Metadata-driven ADF orchestration using Lookup, ForEach, Switch and conditional activities.
- Full and incremental ingestion with configurable watermark columns and file modification filters.
- Parameterized Databricks notebooks with PySpark transformations.
- Full overwrite, append and composite-key merge strategies in the Silver layer.
- Run-level and table-level audit logging, processed record counts and status reporting.
- Gold-layer orchestration and Azure Logic Apps email integration.

## 📑 Contents

- [Solution Architecture](#solution-architecture)
- [Technology Stack](#technology-stack)
- [Data Flow & Medallion Layers](#data-flow--medallion-layers)
- [ADF Pipeline Architecture](#adf-pipeline-architecture)
- [Metadata-Driven Framework](#metadata-driven-framework)
- [Incremental Load Strategy](#incremental-load-strategy)
- [Monitoring & Audit Logging](#monitoring--audit-logging)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [Implementation Status](#implementation-status)
- [Skills Demonstrated](#skills-demonstrated)

## Solution Architecture

```mermaid
flowchart LR
    subgraph SRC["On-premises sources"]
        SQL[SQL Server]
        CSV[CSV files]
    end

    SQL --> SHIR[Self-hosted IR]
    CSV --> SHIR
    SHIR --> ADF[Azure Data Factory]

    META[(Azure SQL metadata<br/>Configuration · Watermarks · Audit)] <--> ADF
    KV[Azure Key Vault] -.-> ADF
    ADF --> LAND[(ADLS Gen2<br/>Landing CSV)]
    ADF -.-> DBX

    subgraph DBX["Azure Databricks · PySpark"]
        BR[(Bronze)]
        SI[(Silver)]
        GO[(Gold targets)]
        BR --> SI --> GO
    end

    LAND --> BR
    ADF --> LA[Azure Logic Apps]
    LA --> EMAIL[Email status report]
```

> The Gold layer and email delivery are represented as configured integration paths. Their end-to-end execution must be validated in the deployed Azure environment.

## Technology Stack

| Technology | Responsibility |
| --- | --- |
| SQL Server | On-premises relational source |
| CSV / File System | On-premises flat-file source |
| Self-hosted Integration Runtime | Secure connectivity between on-premises sources and ADF |
| Azure Data Factory | Pipeline orchestration, ingestion and dependency management |
| Azure Data Lake Storage Gen2 | Landing storage for ingested CSV batches |
| Azure SQL Database | Metadata, watermark and execution audit tables |
| Azure Key Vault | Secret management via the configured linked service |
| Azure Databricks | Notebook execution and lakehouse processing |
| Apache Spark / PySpark | DataFrame transformations and batch processing |
| Delta Lake | Lakehouse table storage and merge operations |
| Azure Logic Apps | HTTP-triggered email status reporting |
| Git / GitHub | Version control for ADF resources and notebooks |

## Data Flow & Medallion Layers

| Layer | Purpose | Processing approach |
| --- | --- | --- |
| **Landing** | Preserve source extracts | ADF copies SQL Server and CSV data into timestamped ADLS folders |
| **Bronze** | Raw lakehouse tables | PySpark reads landing CSVs, adds batch/audit timestamps and appends data |
| **Silver** | Refined, consolidated tables | Process the current Bronze batch and apply the configured FULL, APPEND or MERGE load |
| **Gold** | Business-oriented data products | Metadata-driven execution of target-specific notebooks; implementations to be validated |

### Landing → Bronze

📓 [Landing_To_Bronze.ipynb](databricks_repo/Landing_To_Bronze.ipynb)

- Receives `source_system`, `table_name` and `landing_timestamp` through Databricks widgets.
- Validates required inputs and reads the landing CSV folder.
- Adds `landing_timestamp` and `insert_timestamp`.
- Appends to `adb_caresync_e2e.bronze.<table_name>`.

### Bronze → Silver

📓 [Bronze_To_Silver.ipynb](databricks_repo/Bronze_To_Silver.ipynb)

- Reads the Bronze table filtered by the current landing timestamp.
- Adds insertion and update timestamps.
- Selects the write strategy based on `load_type`.

| Load type | Silver behavior |
| --- | --- |
| `FULL` | Overwrite the target table with schema overwrite enabled |
| `APPEND` | Add new records to the existing target |
| `MERGE` | Insert or update records using one or more configured merge keys; create the table on initial load |

The notebook returns the processed batch record count to ADF for audit logging. During a merge, the existing insertion timestamp is preserved for matched rows.

## ADF Pipeline Architecture

```mermaid
flowchart TD
    M[PL_MASTER] --> S[SQL Server ingestion]
    M --> C[CSV ingestion]
    S --> P[PL_SOURCE_TO_SILVER_MAIN]
    C --> P
    P --> L[Lookup active source tables]
    L --> F[ForEach table]
    F --> I[PL_SOURCE_TO_SILVER_INNER]
    I --> W[Read configuration and watermark]
    W --> SW[Switch source system]
    SW --> CP[Copy to landing]
    CP --> B[Landing to Bronze]
    B --> SI[Bronze to Silver]
    SI --> A[Update audit and watermark]
    A --> G[PL_SILVER_TO_GOLD]
    G --> E[PL_SEND_EMAIL]
```

| Pipeline | Responsibility |
| --- | --- |
| [PL_MASTER](pipeline/PL_MASTER.json) | Runs SQL Server and on-premises CSV branches in parallel, starts Gold after both succeed, then triggers email after Gold succeeds |
| [PL_SOURCE_TO_SILVER_MAIN](pipeline/PL_SOURCE_TO_SILVER_MAIN.json) | Looks up active tables for a source system, iterates through table IDs, initiates audit entries and invokes the inner pipeline |
| [PL_SOURCE_TO_SILVER_INNER](pipeline/PL_SOURCE_TO_SILVER_INNER.json) | Looks up table configuration and watermark, routes source ingestion, runs Bronze and Silver notebooks, and updates audit/watermark |
| [PL_SILVER_TO_GOLD](pipeline/PL_SILVER_TO_GOLD.json) | Looks up active Gold targets, calls target-specific notebooks and handles execution status |
| [PL_SEND_EMAIL](pipeline/PL_SEND_EMAIL.json) | Reads audit records and failure counts, prepares an email payload and calls Azure Logic Apps via a Web activity |

## Metadata-Driven Framework

Instead of creating a pipeline for each source table, CareSync passes the source system and table ID into a reusable pipeline. ADF retrieves operational parameters from Azure SQL Database.

| Control table | Responsibility |
| --- | --- |
| `ctrl.table_config` | Active table list, source system, source schema/table, load type, watermark column, merge key and Gold target configuration |
| `ctrl.watermark` | Last stored watermark value for incremental extraction |
| `ctrl.audit_log` | ADF run ID, table ID, processing stage, status, start/end timestamps and processed record count |

## Incremental Load Strategy

1. Read active table configuration.
2. For non-full loads, retrieve the stored watermark.
3. Extract SQL Server records where the configured watermark column exceeds the stored value. For CSV sources, use the configured modified-datetime filter.
4. Land the data as a timestamped batch and process it in Databricks.
5. Execute the configured Silver write strategy.
6. Update the watermark after successful Silver processing for applicable loads.

Example of the generated SQL extraction pattern (illustrative):

```sql
SELECT *
FROM dbo.source_table
WHERE updated_at > @last_watermark;
```

> For production use, validate timestamp/time-zone handling, late-arriving data, retry behavior and the watermark advancement boundary before relying on incremental completeness.

## Monitoring & Audit Logging

CareSync uses a shared ADF run ID to correlate table-level execution across the pipeline stages.

| Audit field | Description |
| --- | --- |
| `adf_run_id` | Correlation ID for the pipeline execution |
| `table_id` | Metadata-driven table identifier |
| `stage` | Processing stage, such as SOURCE_TO_SILVER or SILVER_TO_GOLD |
| `status` | IN_PROGRESS, SUCCESS or Failed |
| `start_time` / `end_time` | Execution timing |
| `records_written` | Record count reported by the processing notebook |

Databricks notebooks also use Python logging to report parameters, processing steps and exceptions. The email pipeline queries audit status, constructs a payload and submits it to Azure Logic Apps. Currently, the master pipeline only invokes email after the Gold activity succeeds.

## Repository Structure

The ADF resources follow the standard Git-integrated factory folder layout. The tree below highlights verified project files.

```text
CareSync-Project/
├── databricks_repo/
│   ├── Landing_To_Bronze.ipynb
│   ├── Bronze_To_Silver.ipynb
│   └── test.ipynb
├── pipeline/
│   ├── PL_MASTER.json
│   ├── PL_SOURCE_TO_SILVER_MAIN.json
│   ├── PL_SOURCE_TO_SILVER_INNER.json
│   ├── PL_SILVER_TO_GOLD.json
│   └── PL_SEND_EMAIL.json
├── dataset/
│   ├── ds_SqlServerTable1.json
│   ├── ds_DelimitedText1_sink.json
│   ├── ds_onprem_csv_files.json
│   ├── ds_onprem_sink.json
│   └── ds_AzureSqlTable_metadata.json
├── linkedService/
│   ├── Ls_SqlServer1.json
│   ├── ls_ONPREM_FILE_SYSTEM.json
│   ├── ls_AzureDataLakeStorage1.json
│   ├── ls_AzureDatabricks1.json
│   ├── ls_AzureSqlDatabase1.json
│   └── ls_AzureKeyVault1.json
├── integrationRuntime/
│   └── selfhostedintegrationRuntime.json
├── factory/
│   └── adf-CareSync-e2e.json
├── publish_config.json
└── README.md
```

| Directory | Contents |
| --- | --- |
| [pipeline/](pipeline/) | ADF orchestration definitions |
| [dataset/](dataset/) | Parameterized source, sink and metadata datasets |
| [linkedService/](linkedService/) | Connections to external services |
| [integrationRuntime/](integrationRuntime/) | Self-hosted Integration Runtime configuration |
| [databricks_repo/](databricks_repo/) | PySpark notebook implementations |
| [factory/](factory/) | Factory-level settings and global parameters |

## Getting Started

### Prerequisites

- An Azure subscription with Data Factory, ADLS Gen2, Azure SQL Database, Key Vault and Azure Databricks.
- SQL Server and a CSV source directory accessible from a registered Self-hosted Integration Runtime.
- Access to the Databricks catalog, schemas, landing volume and compute resources.
- A Logic Apps workflow for the optional email integration.

### Setup

1. Clone this repository:

   ```bash
   git clone https://github.com/mohit-prajapati1/CareSync-Project.git
   cd CareSync-Project
   ```

2. Configure ADF Git integration and adjust the linked services/datasets to your own environment. Register SHIR and test source and sink connectivity.
3. Provision the Azure SQL control tables in the `ctrl` schema and populate table configuration and initial watermarks. The pipeline SQL provides the expected control-table references.
4. Set up the Databricks catalog `adb_caresync_e2e`, `landing_layer` schema and `landing_volume`, plus Bronze and Silver schemas. Import the notebooks and align workspace paths and permissions.
5. Configure the factory global parameters and the Logic Apps endpoint. Keep credentials and sensitive endpoint values in protected configuration rather than source control.
6. Test the source-to-Silver pipeline for one configured table first. Confirm landing files, Bronze/Silver records, watermark values and the audit log.
7. Validate the Gold notebook paths and email workflow before executing `PL_MASTER` and monitoring the full run in ADF.

> This repository contains environment-specific ADF configuration and notebook code; the setup is not a one-command deployment. Use synthetic or appropriately authorized healthcare data only.

## Implementation Status

| Component | Status in repository |
| --- | --- |
| SQL Server and CSV ingestion | Pipeline definitions available |
| Metadata and watermark processing | Configured in ADF |
| Landing → Bronze | Notebook available |
| Bronze → Silver | Notebook available |
| Silver → Gold | ADF orchestration available; target-specific notebooks and outputs require verification |
| Audit reporting and email | ADF definitions available; deployed delivery requires verification |

### Next Steps

- Add reproducible SQL DDL and sample metadata seed scripts.
- Add and validate Gold business transformations and downstream analytics.
- Add automated pipeline validation, data quality checks and deployment documentation.
- Validate incremental processing, retries, failure reporting and secret management.

## Skills Demonstrated

`Azure Data Factory` · `Azure Databricks` · `ADLS Gen2` · `PySpark` · `Delta Lake` · `SQL Server` · `Azure SQL` · `ETL` · `Medallion Architecture` · `Metadata-driven ingestion` · `Incremental loading` · `Audit logging` · `Git`

---

## Author

**Mohit Prajapati** — Azure Data Engineering Portfolio

[GitHub Profile](https://github.com/mohit-prajapati1)
