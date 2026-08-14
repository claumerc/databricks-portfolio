# OKR Pipeline — Top KPI

Data engineering pipeline for consolidating strategic, operational, financial, environmental, and people-related KPIs into an analytics-ready model.

The project ingests business-maintained spreadsheets and operational datasets, applies normalization and KPI calculation rules, and publishes governed Delta tables for dashboards, reports, and OKR performance monitoring.

> [!IMPORTANT]
> **DATA PRIVACY AND INTELLECTUAL PROPERTY NOTICE**
>
> All sensitive information, proprietary calculation intelligence, business parameters, and organization-specific definitions remain exclusively in the source `DATASET`. They are not included in this repository.
>
> The code published here demonstrates the technical data flow, orchestration, transformation stages, and processing architecture only. Without the private source `DATASET`, its schemas, parameters, and controlled business content, the repository does not disclose confidential data, personal information, or the proprietary business intelligence required to reproduce the organization's results.
>
> **No production dataset, credential, secret, or sensitive business content should ever be committed to this repository.**

## Overview

The pipeline is implemented as Databricks notebooks orchestrated by Apache Airflow. Data moves through four logical layers:

```mermaid
flowchart LR
    A[User files<br/>Excel / CSV] --> B[Raw<br/>Source files]
    B --> C[Standardized<br/>Normalized Delta tables]
    C --> D[Trusted<br/>Business rules and calculations]
    D --> E[Refined<br/>Dimensions and fact tables]
    E --> F[Dashboards and analytics]
```

The resulting model supports actual and forecast performance, monthly and accumulated values, company and regional views, OKR-specific views, ownership-based values, and nominal or inflation-adjusted figures.

## Technology Stack

- Apache Airflow for workflow orchestration
- Azure Databricks for notebook execution
- Apache Spark, PySpark, and Spark SQL for data processing
- Delta Lake for analytical storage
- Azure Data Lake Storage for source and curated data
- Databricks Secrets for environment-specific credentials
- Azure SQL Server as an optional output supported by the utility module

## Repository Structure

```text
.
├── airflow-dags/
│   └── top_kpi/
│       ├── fluxo_top_kpi.py
│       └── fluxo_top_kpi_qualificadores.py
└── databricks-notebooks/
    └── pe/
        └── top_kpi/
            ├── 00_copy_user_file.py
            ├── 01_raw_to_standardized_*.py
            ├── 02_standardized_to_trusted_*.py
            ├── 03_trusted_to_refined_*.py
            ├── kpi/
            │   └── functions_kpi_*.py
            ├── utils/
            │   └── *.py
            └── CONFIGURATION.md
```

Notebook prefixes indicate the processing stage:

| Prefix | Stage | Purpose |
| --- | --- | --- |
| `00` | File ingestion | Copies user-provided files into the Raw layer |
| `01` | Raw → Standardized | Reads source sheets, normalizes schemas, and creates Delta tables |
| `02` | Standardized → Trusted | Applies validation, relationships, and business rules |
| `03` | Trusted → Refined | Builds dimensions and fact tables for analytics |

## Data Flow

### 1. File ingestion

The `00_copy_user_file` notebook receives a `tabela` widget and copies Excel or CSV files from:

```text
dbfs:/mnt/datalake-user-files/pe/top_kpi/<table>
```

to the Raw area:

```text
dbfs:/mnt/datalake/raw/analytics/top_kpi/<table>
```

The main inputs are the `dataset` and `pivot` file groups. Standardization notebooks read specific sheets from these workbooks—for example, `tb_metrica` from `Dataset.xlsx`.

### 2. Standardized layer

The Standardized layer converts the source content into typed Delta tables, adds ingestion metadata, and registers the tables in the configured Databricks database.

It includes reference data such as:

- categories, scenarios, and consolidation rules;
- organizational hierarchy and SPEs;
- metrics, indicators, and metric-to-indicator relationships;
- participation and periodicity;
- inflation and real-term conversion parameters;
- KPI exceptions and indicator guidance.

### 3. Trusted layer

The Trusted layer applies domain rules and produces consistent performance datasets. Its calculations include:

- actual and forecast values;
- monthly and accumulated periods;
- SPE, regional, and OKR views;
- full-value, ownership-share, and CVM-share perspectives;
- nominal and inflation-adjusted values;
- metric-specific multipliers and transformations.

Reusable functions under `utils/` handle the ingestion and aggregation logic for actual, forecast, hierarchy, regional, and accumulated-period variants.

### 4. Refined layer

The Refined layer exposes an analytics-oriented model with dimensions and fact tables.

Main dimensions include:

- category;
- scenario;
- consolidation;
- hierarchy;
- indicator and indicator guide;
- inflation;
- metric and metric-to-indicator mapping;
- origin;
- participation;
- periodicity;
- SPE.

Main facts include performance management and performance metrics. These tables are intended for reporting, dashboarding, and strategic performance analysis.

## KPI Rules

The `kpi/` directory contains independent PySpark modules for indicator-specific calculations. The current codebase covers a broad set of KPIs, including:

- operating efficiency and active-account metrics;
- water and wastewater service quality;
- customer service and complaints;
- billing, tariffs, and delinquency;
- CAPEX, EBITDA, FFO, AFFO, ROE, leverage, debt, and cash;
- health, safety, environmental licensing, people, diversity, and training.

To add or modify a KPI:

1. Create or update its function module under `databricks-notebooks/pe/top_kpi/kpi/`.
2. Keep its output schema compatible with the other KPI DataFrames.
3. Load and invoke the function from the relevant Refined fact notebook.
4. Add its DataFrame to the final union.
5. Validate all supported views: actual/forecast, monthly/accumulated, and SPE/regional where applicable.

## Airflow Workflows

### Full pipeline

`fluxo_dados_top_kpi` runs the complete processing chain:

```text
User files
  → Raw/Standardized reference data
  → Trusted reference data
  → Trusted actual performance
  → Trusted forecast performance
  → Refined dimensions
  → Refined performance facts
```

Its current Airflow configuration includes:

- DAG ID: `fluxo_dados_top_kpi`
- schedule: `0 3 * * *` (daily at 03:00 in the Airflow environment's timezone)
- catchup disabled
- three retries with a ten-minute delay
- failure notification through the `top_kpi_alert_email` Airflow variable
- an existing Databricks cluster identified by the `databricks_east_us2_data_engineering_cluster_id` variable

Although the DAG is tagged as `Mensal` (monthly), its cron expression currently schedules it daily.

### Qualifier pipeline

`fluxo_dados_top_kpi_qualificadores` refreshes source files, reference entities, dimensions, and final facts without running the complete actual and forecast calculation sequence. It is useful when qualifier or reference data changes independently of the full metric calculation flow.

## Configuration

Configure the following properties in the Spark configuration of the Databricks cluster or job:

```text
spark.top_kpi.database.standardized <standardized-database>
spark.top_kpi.database.trusted <trusted-database>
spark.top_kpi.database.refined <refined-database>
spark.top_kpi.secrets.scope <secret-scope>
spark.top_kpi.secrets.azure_sql.host_key <host-secret-key>
spark.top_kpi.secrets.azure_sql.password_key <password-secret-key>
spark.top_kpi.secrets.azure_sql.user_key <user-secret-key>
spark.top_kpi.secrets.azure_sql.database_key <database-secret-key>
spark.okr.datalake.default <abfss-root>
```

See [`CONFIGURATION.md`](databricks-notebooks/pe/top_kpi/CONFIGURATION.md) for the configuration reference.

Never commit real database names, storage addresses, credentials, secret values, or environment-specific identifiers.

## Prerequisites

Before deploying the project, ensure that the target environment provides:

- an Airflow installation compatible with the DAG imports used by this repository;
- the project-specific `okr` Airflow utilities package;
- an Airflow connection named `databricks_east_us2`;
- the required Airflow variables for cluster ID and alert e-mail;
- a Databricks workspace with access to an existing Spark cluster;
- the Spark Excel connector (`com.crealytics.spark.excel`);
- Delta Lake support;
- mounted or otherwise accessible Azure Data Lake paths;
- Databricks secret scope and keys when Azure SQL output is used;
- source workbooks with the sheet names and schemas expected by the notebooks.

## Deployment and Execution

1. Import or synchronize `databricks-notebooks/pe/top_kpi` into the Databricks workspace while preserving its directory structure. Relative `%run` statements depend on this layout.
2. Configure the required Spark properties and secrets.
3. Make the Airflow DAGs available in the Airflow DAG directory.
4. Configure the Databricks connection and required Airflow variables.
5. Upload the expected input workbooks to the user-files area.
6. Trigger the full DAG manually for the first validation run.
7. Confirm that each Delta table is created in the expected database and storage path before enabling the schedule.

The year used by the performance notebooks is derived from the Airflow execution date and passed through the `ano` notebook parameter where configured.

## Operations and Troubleshooting

- Check the Airflow task log first to identify the failed Databricks notebook.
- Review the corresponding Databricks run output and Spark logs.
- Verify that the source workbook exists and contains the expected sheet names.
- Confirm that Spark database and Data Lake properties are configured.
- Check that Delta table locations are accessible and that the cluster has permission to create databases and external tables.
- Validate the Databricks secret scope and keys if an Azure SQL write fails.
- When a KPI calculation fails, inspect both its module in `kpi/` and the upstream metric mappings in Trusted.

File-copy errors in `00_copy_user_file` are logged by the notebook but are caught internally. Therefore, downstream tasks may be the first tasks to fail when an expected source file is missing.

## Known Considerations

- The DAG schedule is daily even though its tags describe a monthly workload.
- Some KPI invocations are commented out in the final fact-building notebook and are therefore not currently included in the output.
- KPI module names and `%run` references should be checked carefully when deploying across filesystems with different Unicode or case-sensitivity behavior.
- The DAGs use legacy Airflow import paths and the contributed Databricks operator; newer Airflow environments may require provider-package import updates.
- The pipeline depends on external infrastructure and source workbook contracts, so it is not designed to run as a standalone local Python application.

## Security

- Keep secrets in Databricks Secrets or an equivalent secret manager.
- Do not place credentials in notebooks, Airflow variables stored as plain text, logs, or versioned files.
- Use separate database names, storage roots, connections, and secret scopes for each environment.
- Apply least-privilege access to Data Lake paths, Databricks clusters, and SQL destinations.

## Contributing

Keep changes small and scoped to one pipeline stage or KPI whenever possible. Before submitting a change:

- confirm that notebook paths referenced by Airflow still exist;
- preserve the schemas used in DataFrame unions;
- validate both full and qualifier workflows when shared reference data changes;
- test all relevant performance perspectives when modifying a KPI;
- update this documentation when configuration or operational behavior changes.

## License

No license file is currently included in this repository. Add an explicit license before distributing or reusing the project outside its intended organization.
