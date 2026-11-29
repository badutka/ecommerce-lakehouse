# Olist E-Commerce Data Engineering Lakehouse

## Project Overview

This project implements a data engineering lakehouse using the [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

The objective is to transform historical e-commerce CSV data into structured, validated and analytics-ready Delta tables using Databricks, Apache Spark and PySpark.

The pipeline follows a medallion architecture, with separate Raw, Bronze, Silver and Gold layers:

- **Raw:** Original source CSV files.
- **Bronze:** Source data ingested into Delta tables with ingestion metadata.
- **Silver:** Cleaned, typed and validated datasets.
- **Gold:** Curated dimensional model consisting of fact and dimension tables.

The project focuses on practical data engineering fundamentals, including batch ingestion, data transformation, Delta Lake storage, dimensional modeling, data quality, referential integrity and reproducibility.

The source dataset is a static historical snapshot. The pipeline therefore uses **full-refresh batch processing**, rather than representing the data as a live or continuously changing source.

**Project status:** Bronze, Silver and Gold implementations have been completed, persisted in Delta tables and validated. Supporting data modeling and data quality documentation is available in the repository.

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Lakehouse development and execution environment |
| Apache Spark / PySpark | Data ingestion and transformations |
| Delta Lake | Transactional storage for Bronze, Silver and Gold tables |
| Unity Catalog | Data organization and discoverability |
| Git / GitHub | Version control and project documentation |
| Python | Supporting development and data processing |

The source CSV files are stored in a Unity Catalog Volume. Google Cloud Storage integration has not been established as part of the current implementation.

## Project Documentation

The README provides an overview of the project. Detailed technical documentation is maintained separately.

| Document | Description |
|---|---|
| [Data Modeling](docs/data_modeling.md) | Gold dimensional model, table grains, surrogate keys, relationships and modeling rationale |
| [Data Quality](docs/data_quality.md) | Validation methodology, integrity checks, reconciliation findings and known source-data limitations |
| `docs/architecture.md` | Planned documentation of the implemented architecture and data lineage |
| `docs/engineering.md` | Planned documentation of pipeline implementation, execution and engineering practices |

The existing data modeling and data quality documents describe the implemented work. Architecture and engineering documentation will be added after the end-to-end pipeline has been reviewed.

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
| Silver | Cleaned, typed, deduplicated and validated datasets |
| Gold | Curated dimensional model consisting of fact and dimension tables |

### Raw

The original Olist CSV files are stored in the Unity Catalog Volume:

`/Volumes/lakehouse/raw/olist_source`

The Raw layer preserves the source files used by the ingestion notebooks.

### Bronze

All nine source datasets are ingested into Delta tables.

The Bronze layer preserves the original source fields, initially represented as strings, and adds ingestion metadata:

- `ingestion_timestamp`
- `source_file`
- `batch_id`

The metadata provides basic ingestion provenance. The current implementation uses full-refresh/overwrite processing; it does not implement persistent batch tracking or incremental file processing.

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

Transformations include:

- Explicit schema definition.
- Controlled data type conversion.
- Null and invalid-value handling.
- Deduplication where applicable.
- Schema alignment.
- Data validation and consistency checks.
- Preservation of source identifiers and relevant source attributes.

The Silver layer provides a consistent foundation for downstream modeling while retaining the meaning and traceability of the source data.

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

The model uses deterministic surrogate keys for the applicable dimensions and a shared role-playing date dimension for order lifecycle dates. The dimensions currently use Type 1 semantics.

See [Data Modeling Documentation](docs/data_modeling.md) for the detailed modeling rationale, table grains, key strategies and relationships.

## Pipeline Implementation Summary

| Layer | Source / Output | Implementation |
|---|---|---|
| Bronze | 9 Olist source datasets | Full-refresh Delta ingestion with source and ingestion metadata |
| Silver | 9 structured Delta tables | Explicit schemas, type conversion, cleansing, deduplication and validation |
| Gold | 5 dimensions and 3 fact tables | Dimensional modeling, surrogate keys and relationship validation |

All three processing layers have been implemented and persisted as Delta tables.

The current pipeline uses full-refresh batch processing. Each execution rebuilds the relevant target tables from the available historical source data rather than processing only new or changed records.

This approach is appropriate for the static dataset and keeps the implementation straightforward and reproducible.

## Key Design Decisions

Several modeling decisions were made deliberately rather than simply following a generic dimensional modeling template.

| Decision | Rationale |
|---|---|
| Deterministic surrogate keys | Hash-based keys provide reproducible identifiers derived from stable business attributes. |
| Composite geography identity | ZIP prefix alone is insufficient to identify a geographic combination; ZIP prefix, city and state are considered together. |
| Customer dimension grain | `customer_unique_id` represents the underlying shopper, whereas multiple `customer_id` values can refer to the same shopper. |
| Shared date dimension | A single date dimension supports multiple order lifecycle dates through role-playing foreign keys. |
| Separate fact tables | Different grains prevent incorrect joins and double counting when analyzing orders, items and payments. |
| Type 1 dimension semantics | The historical snapshot does not provide sufficient evidence to reconstruct reliable historical attribute changes. |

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

All eleven foreign key relationships passed orphan-record checks. Four tested join cardinality scenarios preserved their original row counts.

Financial reconciliation also identified discrepancies already present in the source dataset. These were retained and documented rather than silently adjusted.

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

The architecture and engineering documents will be added to `docs/` after the pipeline review.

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
| Ingestion metadata | Timestamp, source file and batch identifier |
| Dimensional modeling | Five dimensions and three fact tables |
| Dimension history | Type 1 semantics |
| Data validation | Implemented structural and integration checks |
| Cloud storage | Unity Catalog Volume |
| Orchestration | Not yet implemented as an automated job workflow |
| Automated test suite | Not yet implemented |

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

Two additional documents are planned once the complete pipeline has been reviewed:

- **Architecture documentation (`docs/architecture.md`):** The implemented platform architecture, layer organization, table-level lineage and available column-level lineage examples.
- **Engineering documentation (`docs/engineering.md`):** Notebook responsibilities, full-refresh execution behaviour, Delta overwrite strategy, validation practices, development workflow and current engineering limitations.

The existing data modeling and data quality documents will be reviewed at the same time so that all documentation accurately reflects the final implementation.

## Project Goal

The goal is to deliver a clear, reproducible and well-documented Lakehouse implementation that demonstrates practical data engineering skills.

The project emphasizes:

- Structured batch ingestion.
- Medallion architecture.
- PySpark transformations.
- Delta Lake storage.
- Dimensional modeling.
- Data quality and referential integrity.
- Source-to-target validation.
- Version-controlled development.
- Clear technical documentation.

The result is a curated Gold data foundation that can be consumed by a separate Analytics Engineering project using BigQuery and dbt.

The focus is not on adding technologies for their own sake, but on building a data platform whose design, implementation, validation and limitations can be clearly explained.