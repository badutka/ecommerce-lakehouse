
# Olist E-Commerce Data Engineering Lakehouse

## Project Overview

This project implements a data engineering lakehouse using the [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

The objective is to transform historical e-commerce CSV data into structured, validated and analytics-ready Delta tables using Databricks, Apache Spark and PySpark.

The pipeline follows a medallion architecture, with separate Raw, Bronze, Silver and Gold layers:

- **Raw:** Original source CSV files.
- **Bronze:** Source data ingested into Delta tables with ingestion metadata.
- **Silver:** Cleaned, typed and validated datasets.
- **Gold:** Curated dimensional model consisting of fact and dimension tables.

The project focuses on practical data engineering fundamentals, including batch ingestion, data transformation, Delta Lake storage, Unity Catalog, Lakeflow Spark Declarative Pipelines, dimensional modeling, data quality, referential integrity and reproducibility.

The source dataset is a static historical snapshot. The pipeline therefore uses **full-refresh batch processing**, rather than representing the data as a live or continuously changing source.

**Project status:** Bronze, Silver and Gold implementations have been completed, persisted in Delta tables and validated. All three layers are implemented within a single Lakeflow Spark Declarative Pipeline. Supporting data modeling and data quality documentation is available in the repository.

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Lakehouse development and execution environment |
| Apache Spark / PySpark | Data ingestion and transformations |
| Delta Lake | Transactional storage for Bronze, Silver and Gold tables |
| Unity Catalog | Data organization and discoverability |
| Lakeflow Spark Declarative Pipelines | Declarative pipeline definitions, dependencies and data quality expectations |
| Git / GitHub | Version control and project documentation |
| Python | Supporting development and data processing |

The source CSV files are stored in a Unity Catalog Volume. Google Cloud Storage integration has not been established as part of the current implementation.

## Project Documentation

The README provides an overview of the project. Detailed technical documentation is maintained separately.

| Document | Description |
|---|---|
| [Data Modeling](docs/data_modeling.md) | Gold dimensional model, table grains, surrogate keys, relationships and modeling rationale |
| [Data Quality](docs/data_quality.md) | Validation methodology, integrity checks, reconciliation findings and known source-data limitations |
| `docs/architecture.md` | Architecture, pipeline organization, dataset dependencies and data lineage |
| `docs/engineering.md` | Pipeline implementation, execution, validation practices, development workflow and engineering limitations |

The data modeling and data quality documents describe the implemented work. Architecture and engineering documentation will be developed as part of the final end-to-end project review.

## Architecture

The project follows the medallion architecture:

```mermaid
flowchart LR
    A["Olist CSV Sources"] --> B["Raw"]
    B --> C["Bronze"]
    C --> D["Silver"]
    D --> E["Gold"]

    subgraph Lakehouse["Databricks Lakehouse"]
        B
        C
        D
        E
    end

    E --> F["Analytics-Ready Data"]
```

The layers are organized in the Unity Catalog catalog `lakehouse`, using the schemas `raw`, `bronze`, `silver` and `gold`.

| Layer | Responsibility |
|---|---|
| Raw | Original source CSV files stored in a Unity Catalog Volume |
| Bronze | Source data ingested into Delta tables while retaining original fields and ingestion metadata |
| Silver | Cleaned, typed, deduplicated where applicable, and validated datasets |
| Gold | Curated dimensional model consisting of fact and dimension tables |

### Raw

The original Olist CSV files are stored in the Unity Catalog Volume:

`/Volumes/lakehouse/raw/olist_source`

The Raw layer preserves the source files used by the ingestion process.

### Bronze

All nine source datasets are ingested into Delta tables.

The Bronze layer preserves the original source fields, initially represented as strings, and adds ingestion metadata:

- `ingestion_timestamp`
- `source_file`

The metadata provides basic ingestion provenance. The current implementation uses full-refresh/overwrite processing; it does not implement persistent batch tracking or incremental file processing.

The implementation does not currently generate a `batch_id`. Although batch identifiers could be introduced as part of a future ingestion-tracking design, persistent batch tracking is outside the current project scope.

### Silver

The Silver layer contains nine cleaned and structured Delta tables:

- `orders`
- `order_items`
- `order_payments`
- `order_reviews`
- `customers`
- `sellers`
- `products`
- `geolocation`
- `product_category_name_translation`

The Silver layer is implemented using PySpark and Lakeflow Spark Declarative Pipelines. The table definitions are registered dynamically from a shared configuration, while transformation logic, schemas and quality rules are maintained in separate utility modules.

Transformations include:

- Explicit schema definition for each Silver table.
- String trimming and conversion of empty strings to nulls.
- Configured uppercase and lowercase normalization.
- Controlled conversion of numeric and timestamp columns.
- Invalid-cast detection through generated quality flags.
- Missing-value flags for configured fields.
- Order lifecycle chronology checks.
- Primary and composite key validation.
- Geolocation range validation.
- Geolocation duplicate removal using configured columns.
- Final schema alignment to explicitly defined Silver schemas.
- Preservation of source identifiers and ingestion metadata.

Numeric and timestamp conversions use controlled casting so that invalid values can be identified rather than silently accepted as valid typed values. The transformations add flags to make missing values, invalid conversions and selected consistency issues visible to downstream users.

Primary-key validation identifies missing and duplicate keys. These checks do not automatically remove records from the other Silver tables. Geolocation is the exception: exact duplicate combinations across its configured deduplication columns are removed.

The Silver tables retain the source business identifiers and relevant source attributes while providing consistent data types and structures for Gold modeling.

### Gold

The Gold layer contains a dimensional model designed to support analytical queries and downstream data consumption.

It consists of five dimensions and three fact tables.

**Dimensions**

- `dim_customers`
- `dim_geography`
- `dim_products`
- `dim_sellers`
- `dim_date`

**Fact tables**

- `fact_orders`
- `fact_order_items`
- `fact_payments`

The fact tables represent different business grains. Keeping orders, order items and payments separate avoids unintended row multiplication and double counting when the tables are combined for analysis.

The model uses deterministic SHA-256 surrogate keys for the applicable dimensions and an integer `YYYYMMDD` key for the date dimension. A shared role-playing date dimension supports multiple order lifecycle dates. The dimensions currently use Type 1 semantics.

Gold is implemented using PySpark within the same Lakeflow Spark Declarative Pipeline as Bronze and Silver. Dataset configuration, schemas, validation rules, transformations and pipeline registration are maintained in separate modules.

The Gold implementation uses five supporting modules:

- `gold_config.py`
- `gold_schemas.py`
- `gold_validation.py`
- `gold_transformations.py`
- `gold_pipeline.py`

The pipeline registers the five dimensions and three facts from shared dataset configurations. Dimension and fact transformations are handled through reusable dispatch functions, while dataset-specific logic is kept separate.

Gold validation uses intermediate temporary views. These views contain the transformed data and generated validation flags, with Lakeflow expectations applied to the configured quality rules. Final Gold materialized views read from the validation views and select only the columns defined by the corresponding Gold schema. This keeps technical validation columns out of the published dimensional model.

Dependencies between Gold datasets are declared through pipeline dataset references, allowing Lakeflow to establish the execution graph. Dependencies between the layers and Gold datasets are managed within the same pipeline.

See [Data Modeling Documentation](docs/data_modeling.md) for the detailed modeling rationale, table grains, key strategies and relationships.

## Pipeline Implementation Summary

| Layer | Source / Output | Implementation |
|---|---|---|
| Bronze | 9 Olist source datasets | Full-refresh Delta ingestion with source and ingestion metadata |
| Silver | 9 structured Delta tables | Lakeflow Spark Declarative Pipelines, explicit schemas, type conversion, cleansing, quality flags and validation |
| Gold | 5 dimensions and 3 fact tables | Lakeflow Spark Declarative Pipeline, dimensional modeling, surrogate keys, relationship validation and materialized views |

Bronze, Silver and Gold have been implemented and persisted as Delta tables.

The current processing approach uses full-refresh batch processing. Each execution rebuilds the relevant target tables from the available historical source data rather than processing only new or changed records.

Bronze, Silver and Gold are registered as datasets within the same Lakeflow Spark Declarative Pipeline. They are not deployed as separate pipeline resources.

Dependencies between datasets are declared through Lakeflow dataset references. This allows Lakeflow to establish the execution graph across the layers and determine the required execution order.

The approach is appropriate for the static dataset and keeps the implementation straightforward and reproducible.

## Key Design Decisions

Several modeling and engineering decisions were made deliberately rather than simply following a generic dimensional modeling template.

| Decision | Rationale |
|---|---|
| Deterministic surrogate keys | Hash-based keys provide reproducible identifiers derived from stable business attributes. |
| Composite geography identity | ZIP prefix alone is insufficient to identify a geographic combination; ZIP prefix, city and state are considered together. |
| Customer dimension grain | `customer_unique_id` represents the underlying shopper, whereas multiple `customer_id` values can refer to the same shopper. |
| Shared date dimension | A single date dimension supports multiple order lifecycle dates through role-playing foreign keys. |
| Separate fact tables | Different grains prevent incorrect joins and double counting when analyzing orders, items and payments. |
| Type 1 dimension semantics | The historical snapshot does not provide sufficient evidence to reconstruct reliable historical attribute changes. |
| Explicit Silver schemas | Defined schemas make the Silver output structure predictable and prevent unintended intermediate columns from becoming part of the published tables. |
| Configurable Silver transformations | Shared table configuration separates table-specific transformation requirements from reusable transformation logic. |
| Configurable Gold datasets and schemas | Shared configuration and schema registries keep dataset registration and output structures consistent across dimensions and facts. |
| Gold validation views | Intermediate views allow quality expectations to evaluate generated validation flags without exposing those technical columns in final Gold tables. |
| Quality flags rather than automatic deletion | Missing, invalid and duplicate-key conditions remain observable instead of automatically removing records from every Silver dataset. |
| Geolocation deduplication | Exact duplicate combinations are removed using the configured geographic columns. |

The detailed reasoning and implementation decisions are documented in [`docs/data_modeling.md`](docs/data_modeling.md).

## Gold Layer Validation

The Gold layer was validated after persistence to Delta tables.

### Table volumes

| Table | Rows |
|---|---:|
| `dim_geography` | 15,249 |
| `dim_customers` | 96,096 |
| `dim_products` | 32,951 |
| `dim_sellers` | 3,095 |
| `dim_date` | 800 |
| `fact_orders` | 99,441 |
| `fact_order_items` | 112,650 |
| `fact_payments` | 103,886 |

### Validation performed

- Expected table grains and row counts.
- Primary and composite key uniqueness.
- Null checks on required identifiers and keys.
- Surrogate key generation consistency.
- Foreign key integrity across all eleven modeled relationships.
- Join cardinality checks to detect unintended row multiplication.
- Source-to-Gold reconciliation for order items and payments, including monetary totals.
- Pipeline-level data quality expectations on configured validation flags.

All eleven foreign key relationships passed orphan-record checks. Four tested join cardinality scenarios preserved their original row counts.

Financial reconciliation also identified discrepancies already present in the source dataset. These were retained and documented rather than silently adjusted.

The Gold pipeline includes validation logic and Lakeflow expectations. These provide pipeline-level quality observability, but do not replace the separate reconciliation and integration checks documented here.

See [Data Quality Documentation](docs/data_quality.md) for the validation methodology, detailed findings and reconciliation results.

## Known Source Data Issues

Data validation identified several source-data limitations.

| Issue | Finding |
|---|---|
| Orders without items | 775 orders |
| Orders without payments | 1 delivered order |
| Payment reconciliation | 303 differences among 98,665 comparable orders |
| Missing product categories | 610 products |
| Missing English category translations | 2 categories |
| Missing exact geolocation matches | 176 customer and 135 seller geographic combinations |

Financial reconciliation differences were calculated by comparing aggregated payment values against aggregated item prices and freight values at the order grain.

These exceptions are preserved rather than silently corrected or removed. They are not automatically interpreted as pipeline failures or evidence of financial misconduct.

The findings provide opportunities for further investigation in a downstream analytics project, including:

- Payment discrepancies by amount and direction.
- Payment type and installment count.
- Order status and purchase period.
- Orders missing item or payment records.
- Product category and geographic data completeness.

See [Data Quality Documentation](docs/data_quality.md) for the detailed findings and validation methodology.

## Repository Structure

The current repository is organized around the Databricks notebooks and supporting documentation.

```text
ecommerce-lakehouse/
├── LICENSE
├── README.md
├── docs/
│   ├── data_modeling.md
│   └── data_quality.md
├── notebooks/
│   ├── 01_source_exploration.ipynb
│   ├── 02_bronze_ingestion.ipynb
│   ├── 03_silver_transformations.ipynb
│   ├── 04_gold_dimensions.ipynb
│   └── 05_gold_facts.ipynb
├── tests/
│   └── .gitkeep
├── .gitattributes
└── .gitignore
```

The architecture and engineering documents will be added to `docs/` as part of the final project documentation.

The repository contains source code, notebooks and documentation. Delta table contents remain data assets in Databricks and are not committed to GitHub.

## Repository Development Workflow

The project uses trunk-based development with:

- `main` as the primary integrated branch.
- Short-lived feature branches for focused development work.
- Changes committed and integrated into `main` when complete.

Examples of feature branches used during development include:

- `feature/bronze-layer`
- `feature/silver-layer`
- `feature/gold-layer`

Databricks is connected to the GitHub repository. The notebooks and documentation are maintained in the repository so that the implementation can be reviewed and version-controlled.

The aim is to maintain a meaningful development history that reflects actual implementation work, rather than creating artificial commits.

## Current Scope and Limitations

The current implementation deliberately focuses on a straightforward batch Lakehouse built from a static historical dataset.

| Area | Current approach |
|---|---|
| Source | Historical Olist CSV files |
| Processing mode | Full-refresh batch processing |
| Storage format | Delta Lake |
| Data architecture | Raw, Bronze, Silver and Gold |
| Ingestion metadata | Ingestion timestamp and source file |
| Dimensional modeling | Five dimensions and three fact tables |
| Dimension history | Type 1 semantics |
| Data validation | Pipeline expectations, structural checks, referential integrity and source-to-target reconciliation |
| Cloud storage | Unity Catalog Volume |
| Pipeline organization | One Lakeflow pipeline containing Bronze, Silver and Gold |
| Orchestration | Not yet implemented as an automated job workflow |
| Automated test suite | Not yet implemented |
| Incremental batch tracking | Not implemented |

Some engineering capabilities are intentionally outside the current project scope:

- Incremental ingestion and processing.
- Persistent batch tracking and idempotent batch handling.
- CDC and streaming.
- SCD Type 2.
- Automated orchestration and scheduled execution.
- CI/CD and a dedicated automated test suite.
- Direct GCP Cloud Storage integration.

These are not presented as implemented features or requirements for this Lakehouse. More advanced topics such as incremental processing, CDC, streaming and SCD Type 2 may be explored in separate projects where the source data and architecture justify them.

## Future Documentation

The next documentation steps are:

- **Architecture documentation (`docs/architecture.md`):** The implemented platform architecture, pipeline organization, dataset-level lineage, dependencies and selected column-level lineage examples.
- **Engineering documentation (`docs/engineering.md`):** Notebook and module responsibilities, full-refresh execution behaviour, Delta overwrite strategy, validation practices, development workflow, reproducibility and current engineering limitations.

The existing data modeling and data quality documents will be maintained alongside these documents so that the repository accurately describes the implemented solution.

## Project Goal

The goal is to deliver a clear, reproducible and well-documented Lakehouse implementation that demonstrates practical data engineering skills.

The project emphasizes:

- Structured batch ingestion.
- Medallion architecture.
- PySpark transformations.
- Delta Lake storage.
- Lakeflow Spark Declarative Pipelines.
- Dimensional modeling.
- Data quality and referential integrity.
- Source-to-target validation.
- Version-controlled development.
- Clear technical documentation.

The result is a curated Gold data foundation that can be consumed by a separate Analytics Engineering project using BigQuery and dbt.

The focus is not on adding technologies for their own sake, but on building a data platform whose design, implementation, validation and limitations can be clearly explained.
