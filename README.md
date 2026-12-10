# Olist E-Commerce Data Engineering Lakehouse

## Project Overview

This project implements a data engineering lakehouse using the [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

The objective is to transform historical e-commerce CSV data into structured, validated and analytics-ready Delta tables using Databricks, Apache Spark and PySpark.

The pipeline follows a medallion architecture, with separate Raw, Bronze, Silver and Gold layers:

- **Raw:** Original source CSV files.
- **Bronze:** Source data ingested into Delta tables with ingestion metadata.
- **Silver:** Cleaned, typed and validated datasets.
- **Gold:** Curated dimensional model consisting of fact and dimension tables.

The project demonstrates practical data engineering fundamentals, including batch ingestion, data transformation, Delta Lake storage, Unity Catalog, Lakeflow Spark Declarative Pipelines, dimensional modeling, data quality, referential integrity and reproducibility.

The source dataset is a static historical snapshot. The pipeline therefore uses **full-refresh batch processing**, rather than representing the data as a live or continuously changing source.

**Project status:** Bronze, Silver and Gold implementations have been completed, persisted in Delta tables and validated. All three layers are implemented within a single Lakeflow Spark Declarative Pipeline.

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

## Architecture Showcase

The following diagram illustrates the implemented pipeline from source files through the three Delta layers.

![Lakehouse Pipeline Graph](docs/images/lakeflow-full-dag.png)

The project uses the catalog `lakehouse`, organized into the schemas `raw`, `bronze`, `silver` and `gold`.

Bronze, Silver and Gold are registered as datasets within one Lakeflow Spark Declarative Pipeline. Dependencies between datasets are declared through Lakeflow dataset references, allowing the framework to establish the execution graph.

### Medallion Architecture

| Layer | Responsibility |
|---|---|
| Raw | Original source CSV files stored in a Unity Catalog Volume |
| Bronze | Source data ingested into Delta tables with ingestion metadata |
| Silver | Cleaned, typed, deduplicated where applicable, and validated datasets |
| Gold | Curated dimensional model consisting of fact and dimension tables |

### Gold Dimensional Model

The Gold layer consists of five dimensions and three fact tables.

```mermaid
erDiagram

    dim_customers {
        string customer_sk PK
        string customer_unique_id
    }

    dim_geography {
        string geography_sk PK
        string zip_code_prefix
        string city
        string state
    }

    dim_products {
        string product_sk PK
        string product_id
        string product_category_name
        string product_category_name_english
        integer product_name_length
        integer product_description_length
        integer product_photos_qty
        double product_weight_g
        double product_length_cm
        double product_height_cm
        double product_width_cm
    }

    dim_sellers {
        string seller_sk PK
        string seller_id
        string geography_sk FK
    }

    dim_date {
        integer date_sk PK
        date date
        integer year
        integer quarter
        integer month
        string month_name
        integer day_of_month
        integer day_of_week
        string day_name
        integer week_of_year
        boolean is_weekend
    }

    fact_orders {
        string order_id PK
        string customer_id
        string customer_sk FK
        string customer_geography_sk FK
        string order_status
        integer purchase_date_sk FK
        integer approval_date_sk FK
        integer carrier_date_sk FK
        integer delivery_date_sk FK
        integer estimated_delivery_date_sk FK
        timestamp order_purchase_timestamp
        timestamp order_approved_at
        timestamp order_delivered_carrier_date
        timestamp order_delivered_customer_date
        timestamp order_estimated_delivery_date
    }

    fact_order_items {
        string order_id PK
        integer order_item_id PK
        string product_id
        string product_sk FK
        string seller_id
        string seller_sk FK
        timestamp shipping_limit_date
        double price
        double freight_value
    }

    fact_payments {
        string order_id PK
        integer payment_sequential PK
        string payment_type
        integer payment_installments
        double payment_value
    }

    dim_customers ||--o{ fact_orders : "customer_sk"
    dim_geography ||--o{ fact_orders : "customer_geography_sk"
    dim_date ||--o{ fact_orders : "purchase_date_sk"
    dim_date ||--o{ fact_orders : "approval_date_sk"
    dim_date ||--o{ fact_orders : "carrier_date_sk"
    dim_date ||--o{ fact_orders : "delivery_date_sk"
    dim_date ||--o{ fact_orders : "estimated_delivery_date_sk"
    dim_products ||--o{ fact_order_items : "product_sk"
    dim_sellers ||--o{ fact_order_items : "seller_sk"
    fact_orders ||--o{ fact_payments : "order_id"
    dim_geography ||--o{ dim_sellers : "geography_sk"
```

The model keeps orders, order items and payments at separate business grains to prevent unintended row multiplication and double counting.

It uses deterministic SHA-256 surrogate keys for the applicable dimensions, an integer `YYYYMMDD` key for the date dimension, and a shared role-playing date dimension for order lifecycle analysis.

See [Data Modeling](docs/data_modeling.md) for the complete modeling rationale, table grains, key strategies and relationships.

## Implementation Summary

| Layer | Source / Output | Implementation |
|---|---|---|
| Bronze | 9 Olist source datasets | Full-refresh Delta ingestion with source and ingestion metadata |
| Silver | 9 structured Delta tables | Explicit schemas, type conversion, cleansing, quality flags and validation |
| Gold | 5 dimensions and 3 fact tables | Dimensional modeling, surrogate keys, relationship validation and materialized views |

### Silver

The Silver layer provides nine structured datasets:

- `orders`
- `order_items`
- `order_payments`
- `order_reviews`
- `customers`
- `sellers`
- `products`
- `geolocation`
- `product_category_name_translation`

Transformations include string normalization, controlled numeric and timestamp conversion, missing-value and invalid-cast flags, primary-key validation, order lifecycle chronology checks, geolocation range validation and configured geolocation deduplication.

### Gold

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

The dimensions provide descriptive context, while the fact tables preserve their respective business-process grains.

Gold transformations, schemas, validation and pipeline registration are organized into separate supporting modules.

## Validation Highlights

The completed Gold implementation was validated after persistence to Delta tables.

- All eight Gold tables were checked against their expected grains.
- Primary and composite key uniqueness and completeness were validated.
- Deterministic surrogate key generation was checked.
- All eleven modeled foreign key relationships passed orphan-record checks.
- Four tested join scenarios preserved their original row counts.
- Order-item record counts and financial measures reconciled with Silver.
- Payment record counts and payment totals reconciled with Silver.

Validation also identified source-data exceptions, including:

- 775 orders without corresponding order-item records.
- One delivered order without payment records.
- 303 payment reconciliation differences among 98,665 comparable orders.
- 610 products without an assigned category.
- Geographic combinations without exact geolocation matches.

These exceptions are preserved and documented rather than silently corrected or removed.

See [Data Quality](docs/data_quality.md) for detailed validation results, reconciliation methodology and source-data findings.

## Project Documentation

Detailed technical documentation is maintained separately to avoid duplicating explanations across files.

| Document | Description |
|---|---|
| [Architecture](docs/architecture.md) | Lakehouse architecture, medallion layers, Unity Catalog organization, pipeline dependencies and data lineage |
| [Engineering](docs/engineering.md) | Implementation organization, transformation patterns, pipeline engineering, processing behavior and development workflow |
| [Data Modeling](docs/data_modeling.md) | Gold dimensional model, table grains, surrogate keys, relationships, modeling rationale and column-level lineage |
| [Data Quality](docs/data_quality.md) | Validation methodology, pipeline expectations, structural checks, reconciliation findings and source-data limitations |

## Repository Structure

```text
ecommerce-lakehouse/
├── LICENSE
├── README.md
├── docs/
│   ├── architecture.md
│   ├── data_modeling.md
│   ├── data_quality.md
│   ├── engineering.md
│   └── images/
│       ├── lakeflow-full-dag.png
│       ├── gold-dimensional-model.png
│       ├── uc-lineage-dim-customers.png
│       ├── uc-lineage-dim-geography.png
│       ├── uc-lineage-dim-products.png
│       ├── uc-lineage-dim-sellers.png
│       ├── uc-lineage-dim-date.png
│       ├── uc-lineage-fact-orders.png
│       ├── uc-lineage-fact-order-items.png
│       └── uc-lineage-fact-payments.png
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

The image filenames shown above describe the intended documentation assets. The lineage screenshots for the six remaining Gold tables are placeholders to be populated.

The repository contains source code, notebooks and documentation. Delta table contents remain data assets in Databricks and are not committed to GitHub.

## Development Workflow

The project uses trunk-based development:

- `main` is the primary integrated branch.
- Short-lived feature branches are used for focused development.
- Completed changes are integrated into `main`.

Examples of feature branches used during development include:

- `feature/bronze-layer`
- `feature/silver-layer`
- `feature/gold-layer`

Databricks is connected to the GitHub repository. Notebooks and documentation are maintained under version control so that implementation changes can be reviewed and tracked.

## Current Scope and Limitations

The current implementation deliberately focuses on a straightforward batch lakehouse built from a static historical dataset.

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

The following capabilities are outside the current project scope:

- Incremental ingestion and processing.
- Persistent batch tracking and idempotent batch handling.
- CDC and streaming.
- SCD Type 2.
- Automated orchestration and scheduled execution.
- CI/CD and a dedicated automated test suite.
- Direct GCP Cloud Storage integration.

These are potential future extensions rather than implemented features.

## Project Goal

The goal is to deliver a clear, reproducible and well-documented lakehouse implementation that demonstrates practical data engineering skills.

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