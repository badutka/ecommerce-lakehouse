# Lakehouse Architecture and Data Lineage

## 1. Purpose

This document describes the implemented architecture of the Olist E-Commerce Data Engineering Lakehouse.

It covers:

- The Databricks lakehouse environment.
- Unity Catalog organization and storage.
- The Raw, Bronze, Silver and Gold layers.
- The shared Lakeflow Spark Declarative Pipeline.
- Dataset dependencies and execution flow.
- Data lineage and its different levels.
- Architectural boundaries and current limitations.

The document focuses on how the platform is organized and how its components relate to one another. Implementation details, transformation patterns and development practices are covered in [Engineering](engineering.md).

## 2. Architecture Overview

The project uses a medallion architecture to transform the historical Olist CSV dataset into structured Delta tables.

The architecture separates source-file storage, ingestion, data preparation and analytical modeling into logical layers.

```mermaid
flowchart TD
    A["Olist historical CSV files"]
    B["Unity Catalog Volume<br/>lakehouse.raw"]
    C["Bronze Delta datasets<br/>9 source datasets"]
    D["Silver Delta datasets<br/>9 structured datasets"]
    E["Gold dimensions<br/>5 dimensions"]
    F["Gold facts<br/>3 fact tables"]
    G["Analytics-ready Delta tables"]

    A --> B
    B --> C
    C --> D
    D --> E
    D --> F
    E --> F
    F --> G

    subgraph UC["Databricks Unity Catalog: lakehouse"]
        B
        subgraph Pipeline["One Lakeflow Spark Declarative Pipeline"]
            C
            D
            E
            F
        end
    end
```

The Raw layer contains the source files. Bronze, Silver and Gold are registered as datasets within the same Lakeflow Spark Declarative Pipeline.

The diagram represents logical data flow. It does not imply that each layer is deployed as an independent pipeline or that Gold is a separate pipeline resource.

## 3. Platform and Storage Organization

### 3.1 Technology environment

The implementation uses:

- Databricks Free Edition as the development and execution environment.
- Apache Spark and PySpark for data processing.
- Delta Lake for persisted lakehouse tables.
- Unity Catalog for data organization.
- Lakeflow Spark Declarative Pipelines for declarative dataset registration, dependencies and expectations.
- Git and GitHub for version control.
- Python for supporting implementation logic.

The source CSV files are stored in a Unity Catalog Volume. A Google Cloud Storage integration is not part of the current implementation.

### 3.2 Unity Catalog organization

The project uses the catalog `lakehouse` and four schemas:

| Schema | Purpose |
|---|---|
| `raw` | Source-file storage and organization |
| `bronze` | Ingested source datasets |
| `silver` | Cleaned and structured datasets |
| `gold` | Analytical dimensions and facts |

The source files are stored in:

`/Volumes/lakehouse/raw/olist_source`

The Raw layer is file-based. Bronze, Silver and Gold are persisted as Delta datasets.

This organization separates the original source files from the structured outputs produced by the pipeline.

### 3.3 Logical data organization

The catalog and schema structure provides a consistent way to identify datasets by processing stage.

The schemas represent logical data boundaries. They do not correspond to separate Lakeflow pipeline resources.

Bronze, Silver and Gold are registered within the same pipeline, allowing dependencies to be declared between datasets across the layers.

## 4. Medallion Layer Responsibilities

### 4.1 Raw

Raw contains the original Olist CSV files stored in the Unity Catalog Volume.

The source files provide the input to the ingestion process.

The Raw layer preserves the available historical source snapshot. It is not a continuously updated operational source.

### 4.2 Bronze

Bronze contains nine Delta datasets ingested from the source CSV files.

The layer retains the original source fields, initially represented as strings, and adds:

- `ingestion_timestamp`
- `source_file`

Bronze provides a persisted representation of the ingested source data and basic ingestion provenance.

The current implementation uses full-refresh processing. It does not maintain persistent batch identifiers or incremental file-processing state.

### 4.3 Silver

Silver contains nine structured Delta datasets.

It provides the typed and cleaned representation used by downstream Gold transformations.

The layer applies configured cleansing, normalization, type conversion, validation flags, key checks and geolocation deduplication.

Silver retains source business identifiers and relevant source attributes so that downstream transformations can resolve relationships and preserve traceability.

### 4.4 Gold

Gold contains the analytical dimensional model.

**Dimensions**

- `dim_customers`
- `dim_geography`
- `dim_products`
- `dim_sellers`
- `dim_date`

**Facts**

- `fact_orders`
- `fact_order_items`
- `fact_payments`

The facts retain separate business grains. Dimensions provide descriptive context and surrogate-key relationships.

The detailed table structures, grains, key strategies and modeling rationale are documented in [Data Modeling](data_modeling.md).

## 5. Lakeflow Pipeline Organization

### 5.1 One shared pipeline

Bronze, Silver and Gold are implemented within one Lakeflow Spark Declarative Pipeline.

The pipeline registers datasets across the three processing layers. It is not divided into independent Bronze, Silver and Gold pipeline resources.

This arrangement allows Lakeflow to manage dependencies across the layers within a single declared dataset graph.

The Unity Catalog schemas still provide logical separation between the outputs.

### 5.2 Dataset dependencies

Dependencies are declared through Lakeflow dataset references.

Within the pipeline, downstream datasets refer to their upstream datasets rather than treating them as unrelated external tables. The implementation uses Lakeflow dependency mechanisms, including dataset reads such as `dp.read()` where applicable.

This allows Lakeflow to infer the dataset dependency graph and determine the required execution order.

The high-level dependency flow is:

```mermaid
flowchart TD
    A["Raw source files"]
    B["Bronze datasets"]
    C["Silver datasets"]

    A --> B
    B --> C

    C --> D["Gold dimensions"]
    C --> E["Gold facts"]

    D --> E
    E --> F["Published Gold datasets"]
```

The diagram is a logical overview. Individual Gold datasets have more specific dependencies.

### 5.3 Gold dataset dependencies

The main Gold relationships include:

| Dataset | Upstream dependencies |
|---|---|
| `dim_customers` | Silver customer data |
| `dim_geography` | Silver customer and seller geographic attributes |
| `dim_products` | Silver products and category translations |
| `dim_sellers` | Silver sellers and `dim_geography` |
| `dim_date` | Silver order lifecycle timestamps |
| `fact_orders` | Silver orders and customers; `dim_customers`, `dim_geography` and `dim_date` |
| `fact_order_items` | Silver order items; `dim_products` and `dim_sellers` |
| `fact_payments` | Silver payments and `fact_orders` |

These dependencies allow dimensions and facts to be built from their required Silver inputs and other Gold datasets.

For example, `fact_orders` resolves customer, geography and lifecycle date keys through its dimension dependencies. `fact_order_items` resolves product and seller keys. `fact_payments` uses the order fact as its order reference.

The detailed relationships and foreign key definitions are documented in [Data Modeling](data_modeling.md).

### 5.4 Gold validation and published datasets

Gold uses an intermediate validation stage followed by a final materialized view.

The validation stage applies the configured transformation logic and generates technical quality flags. Lakeflow expectations evaluate the configured rules.

The final materialized view selects the columns defined by the Gold schema. Validation flags and intermediate technical columns are therefore not part of the published dimensional tables.

The intermediate validation views are pipeline datasets, not additional persisted business tables in the Gold model.

The validation approach and observed results are described in [Data Quality](data_quality.md).

## 6. Processing and Execution Model

### 6.1 Historical batch processing

The Olist source is a static historical snapshot.

The project therefore uses full-refresh batch processing rather than continuous ingestion or incremental change processing.

The pipeline rebuilds the relevant target datasets from the available source data and declared dependencies.

This approach is suitable for the current dataset and keeps repeated executions straightforward.

### 6.2 Persistence

Bronze, Silver and Gold outputs are persisted as Delta tables.

The Raw source files remain in the Unity Catalog Volume.

The Delta data assets are managed in Databricks and are not committed to the GitHub repository.

### 6.3 Reproducibility

The current architecture supports repeatable processing of the available historical snapshot.

Deterministic dimension surrogate keys contribute to reproducibility because the same configured business-key inputs generate the same keys.

However, deterministic keys alone do not provide incremental processing, persistent batch tracking, automated recovery or historical dimension tracking.

Those capabilities are outside the current implementation.

## 7. Data Lineage

Data lineage describes how data moves through the platform and how downstream datasets depend on upstream datasets.

For this project, lineage can be considered at three levels.

| Lineage level | What it describes |
|---|---|
| Layer-level lineage | Movement from source files through Bronze, Silver and Gold |
| Dataset-level lineage | Dependencies between individual pipeline datasets |
| Column-level lineage | How selected source attributes contribute to downstream columns |

### 7.1 Layer-level lineage

Layer-level lineage describes the overall movement of data:

`Olist CSV files → Bronze → Silver → Gold`

This flow is represented by the architecture diagrams in this document and the pipeline graph showcased in the [README](../README.md).

### 7.2 Dataset-level lineage

Dataset-level lineage describes the dependencies between individual datasets.

For example:

- Silver `orders` contributes to `fact_orders`.
- Silver `order_items` contributes to `fact_order_items`.
- Silver `order_payments` contributes to `fact_payments`.
- Gold dimensions provide surrogate keys to the corresponding fact tables.
- `fact_orders` provides the order reference used by `fact_payments`.

These dependencies are declared within the Lakeflow pipeline and allow the framework to establish the execution graph.

### 7.3 Column-level lineage

Column-level lineage describes how individual output columns are derived from upstream attributes.

Unity Catalog lineage capabilities can be used to explore these relationships for persisted datasets.

Selected column-level lineage screenshots are maintained in [Data Modeling](data_modeling.md), alongside the corresponding Gold table descriptions.

The dimensional model ERD serves a different purpose: it describes Gold table structure and relationships, not the complete transformation lineage from source files.

### 7.4 Lineage boundaries

The project documents the logical dataset dependencies and includes selected Unity Catalog column-level lineage examples.

The lineage screenshots are intended to reflect the actual persisted implementation rather than manually inferred transformations.

The documentation does not claim that every Gold column has been independently captured in a lineage screenshot.

## 8. Architecture Boundaries and Limitations

The current architecture is intentionally focused on a historical batch lakehouse.

| Area | Implemented approach |
|---|---|
| Source | Static historical Olist CSV files |
| Source storage | Unity Catalog Volume |
| Data layers | Raw, Bronze, Silver and Gold |
| Structured storage | Delta Lake |
| Catalog organization | One catalog with four schemas |
| Pipeline resources | One Lakeflow Spark Declarative Pipeline for Bronze, Silver and Gold |
| Processing | Full-refresh batch |
| Dataset dependencies | Lakeflow dataset references |
| Gold model | Five dimensions and three facts |
| Dimension history | Type 1 semantics |
| Orchestration | No automated scheduled job workflow |
| Incremental processing | Not implemented |
| CDC and streaming | Not implemented |
| Cloud object storage integration | No GCS integration established |

The architecture does not currently implement:

- Incremental ingestion or processing.
- Persistent batch tracking.
- CDC or streaming.
- SCD Type 2.
- Automated scheduled orchestration.
- CI/CD deployment.
- A dedicated automated test suite.
- Direct Google Cloud Storage integration.

These are potential future extensions, not existing components of the platform.

## 9. Related Documentation

| Document | Scope |
|---|---|
| [README](../README.md) | Project overview, technology stack, implementation summary and showcase diagrams |
| [Engineering](engineering.md) | Implementation organization, transformation patterns, processing behavior and development workflow |
| [Data Modeling](data_modeling.md) | Gold table grains, surrogate keys, relationships and modeling rationale |
| [Data Quality](data_quality.md) | Validation methodology, structural checks, reconciliation and source-data limitations |

## 10. Summary

The implemented solution is a Databricks lakehouse organized around Raw, Bronze, Silver and Gold data layers.

The source files are stored in a Unity Catalog Volume. Bronze, Silver and Gold are persisted as Delta datasets and registered within one Lakeflow Spark Declarative Pipeline.

Lakeflow dataset references establish dependencies across the layers and between Gold dimensions and facts.

The architecture is designed for repeatable full-refresh processing of the historical Olist snapshot. It provides a clear foundation for analytical consumption while keeping unimplemented capabilities such as incremental processing, automated orchestration and streaming outside the stated project scope.