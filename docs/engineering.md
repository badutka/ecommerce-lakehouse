# Engineering Implementation and Development Practices

## 1. Purpose

This document describes the engineering practices and implementation organization used in the Olist E-Commerce Lakehouse.

It covers:

- Repository and notebook organization.
- Supporting implementation modules.
- Configuration-driven development patterns.
- Pipeline registration and transformation organization.
- Full-refresh processing and Delta storage.
- Data quality and validation implementation.
- Reproducibility and operational considerations.
- Version control and development workflow.
- Current engineering limitations and possible future improvements.

The document focuses on how the pipeline is implemented and maintained. The overall platform architecture is described in [Architecture](architecture.md), the dimensional model in [Data Modeling](data_modeling.md), and validation methodology and results in [Data Quality](data_quality.md).

## 2. Development Environment and Technology

The project is developed and executed in Databricks Free Edition.

The implementation uses:

| Technology | Engineering role |
|---|---|
| Python | Supporting configuration and transformation logic |
| Apache Spark / PySpark | Distributed data processing |
| Delta Lake | Persisted table storage |
| Unity Catalog | Catalog, schema and volume organization |
| Lakeflow Spark Declarative Pipelines | Dataset registration, dependency management and expectations |
| Git / GitHub | Source control and documentation management |
| Databricks notebooks | Exploration and layer-oriented development |

The source CSV files are stored in a Unity Catalog Volume at:

`/Volumes/lakehouse/raw/olist_source`

The project does not currently use a direct Google Cloud Storage integration.

## 3. Repository and Development Organization

### 3.1 Repository structure

The repository contains project documentation, Databricks notebooks and supporting repository files.

```text
ecommerce-lakehouse/
├── LICENSE
├── README.md
├── docs/
│   ├── architecture.md
│   ├── data_modeling.md
│   ├── data_quality.md
│   └── engineering.md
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

The notebook names indicate the intended development sequence:

| Notebook | Role |
|---|---|
| `01_source_exploration.ipynb` | Source-data exploration |
| `02_bronze_ingestion.ipynb` | Bronze ingestion work |
| `03_silver_transformations.ipynb` | Silver transformation work |
| `04_gold_dimensions.ipynb` | Gold dimension development |
| `05_gold_facts.ipynb` | Gold fact development |

The repository provides a version-controlled record of the project implementation and its documentation.

Delta table contents remain data assets in Databricks. They are not committed to GitHub.

The repository tree describes files maintained in the project repository. It does not assign unverified repository paths to supporting implementation modules or Databricks resources.

### 3.2 Layer-oriented development

The project is organized around the medallion layers:

1. Raw source files provide the historical input.
2. Bronze ingestion persists the source datasets with ingestion metadata.
3. Silver transformations create structured, typed and validated datasets.
4. Gold transformations create the dimensional model.

This organization separates source preservation, data preparation and analytical modeling.

The layers are logically distinct but are registered within one Lakeflow Spark Declarative Pipeline.

## 4. Implementation Organization

### 4.1 Bronze implementation

Bronze ingests nine source datasets into Delta tables.

The implementation retains the original source fields, initially represented as strings, and adds:

- `ingestion_timestamp`
- `source_file`

The ingestion process uses full-refresh/overwrite behavior against the available historical source files.

The current implementation does not maintain persistent batch identifiers, incremental file-processing state or a separate batch-control framework.

### 4.2 Silver implementation

Silver uses explicit schemas and shared configuration to define the nine structured datasets.

The implementation separates table-specific requirements from reusable transformation behavior.

The transformation process includes:

- String normalization.
- Empty-string handling.
- Configured casing.
- Controlled numeric and timestamp conversion.
- Missing-value and invalid-conversion flags.
- Order lifecycle chronology checks.
- Primary and composite key validation.
- Geolocation range checks.
- Configured geolocation deduplication.
- Final schema projection.

The explicit schema approach makes the published Silver structure predictable.

Quality flags make selected record-level issues observable without requiring all invalid or duplicate records to be removed.

The current Silver expectation registry uses warning rules for its configured checks. Its drop and fail rule categories are currently empty.

### 4.3 Gold implementation

Gold uses a modular, configuration-driven implementation.

The five supporting modules have the following responsibilities:

| Module | Responsibility |
|---|---|
| `gold_config.py` | Defines Gold dimension and fact configurations, source datasets, dependencies and target names |
| `gold_schemas.py` | Defines output schemas for Gold datasets |
| `gold_validation.py` | Defines quality rules, generates validation flags and dispatches validation logic |
| `gold_transformations.py` | Implements reusable transformation functions and dataset-specific dimension and fact logic |
| `gold_pipeline.py` | Registers Gold datasets and their validation and output stages with Lakeflow |

The modules separate configuration, schema definition, validation, transformation and pipeline registration.

This keeps dataset registration consistent while allowing dimensions and facts to retain their own transformation logic.

The module names are provided without assigning repository paths that have not been established.

## 5. Configuration-Driven and Reusable Patterns

### 5.1 Shared configuration

The Silver and Gold implementations use configuration to describe dataset-specific requirements.

This reduces the need to repeat common registration and processing structures for every dataset.

Configuration is particularly useful where multiple datasets share a common pattern but differ in their:

- Source datasets.
- Target names.
- Output schemas.
- Key columns.
- Transformation requirements.
- Validation rules.
- Upstream dependencies.

The configuration describes dataset behavior, while reusable functions implement common processing operations.

### 5.2 Explicit schemas

Explicit schemas are used to control the structure of Silver and Gold outputs.

This avoids relying solely on inferred schemas and reduces the risk of unintended intermediate columns becoming part of published datasets.

In Silver, final schema alignment selects the fields defined by the corresponding Silver schema.

In Gold, final materialized views select the columns defined by the corresponding Gold schema.

This makes the published table structures predictable and keeps intermediate technical columns separate from the business-facing outputs.

### 5.3 Dataset-specific transformation logic

Reusable functions do not remove the need for dataset-specific logic.

Dimensions and facts have different business grains, source relationships and transformation requirements.

The implementation therefore combines shared processing patterns with dataset-specific transformation functions.

The goal is to avoid unnecessary duplication without forcing unrelated datasets into an identical transformation.

## 6. Lakeflow Pipeline Engineering

### 6.1 Shared pipeline registration

Bronze, Silver and Gold are registered within one Lakeflow Spark Declarative Pipeline.

The project does not deploy one pipeline resource per layer.

This means that dependencies can be expressed between datasets across the layers within the same pipeline.

The Unity Catalog schemas provide logical separation for persisted outputs, while Lakeflow manages the declared dataset dependencies.

### 6.2 Dependency declaration

Downstream datasets use Lakeflow dataset references to read their upstream dependencies.

This includes dependencies from Silver into Gold and dependencies between Gold datasets.

The implementation uses Lakeflow dependency mechanisms, including `dp.read()` where applicable, so the framework can infer the dataset graph.

This allows Lakeflow to determine execution order based on the declared dependencies rather than relying on a manually maintained execution sequence.

### 6.3 Gold validation stages

Gold separates intermediate validation from the final published output.

The general pattern is:

1. Read the required Silver and Gold dependencies.
2. Apply the dataset transformation.
3. Generate validation flags.
4. Apply configured Lakeflow expectations.
5. Read the validated intermediate dataset in the final materialized view.
6. Select the columns defined by the final Gold schema.

The validation views are intermediate pipeline datasets rather than additional persisted business tables.

The final schema projection keeps technical validation flags out of the published dimensional model.

### 6.4 Expectation behavior

Lakeflow expectations provide configurable handling of records that violate quality conditions.

The project uses three rule categories:

| Category | Behavior |
|---|---|
| Warning | Records violations without removing the row |
| Drop | Removes records that violate the configured condition |
| Fail | Fails the pipeline when the configured condition is violated |

The Silver registry currently uses warning rules for its configured checks. Its drop and fail dictionaries are empty.

Gold uses a separate registry with dataset-specific rule categories. The fact quality rules currently use warning behavior so that records remain available while validation issues are observable.

Expectation behavior depends on the configured category. A warning does not prevent a record from reaching the final materialized view.

The detailed rules and their validation results are documented in [Data Quality](data_quality.md).

## 7. Full-Refresh Processing and Delta Storage

### 7.1 Processing strategy

The source is a static historical snapshot, so the project uses full-refresh batch processing.

Each execution rebuilds the relevant target datasets from the available source data and declared dependencies.

The implementation does not process only newly arrived or changed records.

### 7.2 Delta persistence

Bronze, Silver and Gold outputs are persisted as Delta tables.

Delta Lake provides the storage format used by the structured layers.

The current processing approach does not implement a separate incremental state-management or batch-control mechanism.

### 7.3 Reproducibility

The full-refresh approach makes it possible to rebuild the modeled outputs from the available source snapshot.

Reproducibility is supported by:

- Retained source files.
- Explicit schemas.
- Shared transformation configuration.
- Declared dataset dependencies.
- Deterministic dimension surrogate keys.
- Documented validation checks.

Deterministic surrogate keys provide stable identifiers for the same configured business-key inputs across repeated executions.

They do not, on their own, implement incremental loading, idempotent batch management or historical dimension tracking.

### 7.4 Operational boundaries

The current project does not implement:

- Persistent batch identifiers.
- Incremental source-file processing.
- Delta MERGE-based incremental loading.
- CDC.
- Streaming.
- SCD Type 2.
- Automated scheduled execution.
- Automated recovery or alerting.

The full-refresh approach is appropriate for the current static dataset. A future change to incremental processing would require additional design for source change detection, idempotency, state management and reconciliation.

## 8. Validation and Verification Practices

### 8.1 Different levels of validation

The project uses several complementary forms of validation.

| Validation level | Purpose |
|---|---|
| Transformation-level flags | Identify selected record-level issues during processing |
| Lakeflow expectations | Apply configured warning, drop or fail behavior |
| Structural validation | Check table grains, keys and required fields |
| Referential integrity | Identify fact or dimension records with unresolved references |
| Join cardinality | Detect unintended row multiplication |
| Source-to-target reconciliation | Verify that important counts and measures are preserved |

These checks serve different purposes.

For example, a successful type conversion does not prove that a value is business-valid. Likewise, a successful pipeline update does not, by itself, prove that all financial measures reconcile.

### 8.2 Silver verification

Silver validation includes:

- Explicit output schema alignment.
- Missing-value checks.
- Invalid numeric and timestamp conversion flags.
- Primary and composite key checks.
- Order lifecycle chronology checks.
- Geolocation coordinate range checks.
- Configured geolocation deduplication.

Duplicate keys in the Silver datasets are generally flagged rather than automatically removed. Geolocation has a specific exact-combination deduplication rule.

### 8.3 Gold verification

Gold validation includes:

- Expected table grains.
- Key uniqueness and completeness.
- Surrogate key consistency.
- Dimension lookup coverage.
- Foreign key orphan checks.
- Join cardinality checks.
- Source-to-target reconciliation for order items and payments.
- Pipeline-level expectations on configured validation flags.

The completed integration review verified eleven foreign key relationships and four join cardinality scenarios.

Order-item record counts and price and freight totals matched their Silver source. Payment record counts and payment totals also matched their Silver source.

The detailed table volumes, validation results and source-data exceptions are maintained in [Data Quality](data_quality.md).

### 8.4 Pipeline expectations versus independent checks

Pipeline expectations provide observability and configured enforcement during pipeline execution.

They do not replace independent integration checks.

For example:

- A warning expectation can record a violation while retaining the record.
- A foreign key check does not establish that the referenced business attributes are semantically correct.
- A successful join does not necessarily establish that measures from different business processes reconcile.
- A successful type conversion does not establish that a numeric value is within an acceptable business range.

Independent structural and reconciliation checks are therefore part of the documented validation approach.

### 8.5 Automated testing status

The repository currently contains a `tests/` directory with a `.gitkeep` placeholder.

A dedicated automated test suite has not been implemented.

The documented validation results describe checks performed during development and integration review. They should not be interpreted as evidence of a continuously running automated test framework.

## 9. Version Control and Development Workflow

### 9.1 Trunk-based development

The project uses trunk-based development.

- `main` is the primary integrated branch.
- Short-lived feature branches are used for focused development.
- Completed changes are integrated into `main`.

Examples of feature branches used during development include:

- `feature/bronze-layer`
- `feature/silver-layer`
- `feature/gold-layer`

The workflow avoids maintaining a long-lived `develop` branch.

### 9.2 Databricks and GitHub

Databricks is connected to the GitHub repository.

Notebooks and documentation are maintained under version control so that implementation changes and project explanations can be reviewed.

The repository contains source code, notebooks and documentation. Persisted Delta table contents remain in Databricks rather than being committed to GitHub.

### 9.3 Development history

The intended workflow is to use commits and feature branches to represent actual implementation work.

The development history should reflect meaningful changes rather than artificial or reconstructed activity.

### 9.4 CI/CD status

Automated CI/CD deployment is not currently implemented.

The current workflow relies on Git and the connected Databricks development environment. There is no documented automated build, test and deployment pipeline.

## 10. Current Engineering Limitations

The implementation deliberately focuses on a reproducible historical batch lakehouse.

| Engineering area | Current status |
|---|---|
| Batch ingestion | Implemented |
| Bronze, Silver and Gold Delta datasets | Implemented |
| Shared Lakeflow pipeline | Implemented |
| Dataset dependency declarations | Implemented |
| Explicit Silver and Gold schemas | Implemented |
| Configured data quality expectations | Implemented |
| Gold structural and integration validation | Completed |
| Full-refresh processing | Implemented |
| Persistent batch tracking | Not implemented |
| Incremental processing | Not implemented |
| CDC and streaming | Not implemented |
| SCD Type 2 | Not implemented |
| Automated scheduled orchestration | Not implemented |
| Dedicated automated test suite | Not implemented |
| CI/CD | Not implemented |
| Automated quality alerting | Not implemented |
| Direct GCS integration | Not implemented |

These limitations are consistent with the project scope and source characteristics.

The static historical dataset does not require continuous ingestion to demonstrate the implemented lakehouse patterns.

## 11. Potential Engineering Improvements

The following improvements could be considered if the project evolves beyond its current historical batch scope.

### 11.1 Automated tests

A dedicated test suite could formalize checks that are currently part of development and integration validation.

Potential tests include:

- Schema conformance.
- Primary and composite key uniqueness.
- Required-field completeness.
- Surrogate key consistency.
- Foreign key integrity.
- Join cardinality.
- Source-to-target row counts and measure reconciliation.

### 11.2 Automated orchestration

A scheduled job workflow could provide repeatable execution without requiring manual pipeline updates.

This would require an explicit operational design for scheduling, failure handling, retries and monitoring.

### 11.3 Incremental processing

Incremental processing could be introduced if the source begins providing new or changed records.

This would require:

- Reliable source change detection.
- Persistent processing state or batch tracking.
- Idempotent loading behavior.
- Appropriate Delta write or merge strategies.
- Reconciliation between source changes and target updates.

Deterministic surrogate keys would be useful for stable dimension lookups but would not replace these requirements.

### 11.4 Historical dimension tracking

SCD Type 2 could be evaluated if reliable historical source versions become available and there is a business requirement to report historical attribute states.

The design would need effective dates, version management and fact-to-dimension historical resolution.

### 11.5 CI/CD

A future CI/CD workflow could automate selected checks and deployment steps.

It should be introduced alongside a defined test suite and a clear separation between development and deployment environments.

### 11.6 Operational monitoring

Operational monitoring could track:

- Pipeline execution outcomes.
- Dataset row counts.
- Data quality expectation metrics.
- Source-data anomaly rates.
- Reconciliation differences.
- Processing duration and resource behavior.

Scheduled monitoring and automated alerting are not part of the current implementation.

## 12. Summary

The project uses a modular, configuration-driven engineering approach to implement a historical batch lakehouse.

Bronze, Silver and Gold are registered within one Lakeflow Spark Declarative Pipeline. Explicit schemas, reusable transformations, dataset references and configured expectations provide a consistent structure across the layers.

The current implementation supports full-refresh processing and has completed documented structural and integration validation of the Gold model.

Version control is maintained through GitHub and a trunk-based workflow.

Incremental processing, automated orchestration, CI/CD, a dedicated automated test suite and operational alerting remain outside the current implementation.

These boundaries are documented so that the project can be evaluated on the capabilities it actually demonstrates, without implying that planned production-oriented features are already available.