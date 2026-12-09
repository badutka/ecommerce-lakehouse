
# Data Quality, Validation and Source Data Limitations

## 1. Purpose

This document describes the data quality approach used in the Olist E-Commerce Lakehouse.

It covers:

- Validation performed across the Bronze, Silver and Gold layers.
- Silver transformation and quality expectation behavior.
- Gold transformation and pipeline-level quality expectations.
- Structural integrity of the Gold dimensional model.
- Source-to-target reconciliation.
- Known limitations and anomalies in the Olist dataset.
- Opportunities for future data quality monitoring and analytical investigation.

An important distinction is made between:

1. **Pipeline and modeling quality:** whether data is processed, transformed and modeled correctly.
2. **Source data quality:** whether the original dataset contains missing, inconsistent or unexpected information.

A source-data anomaly should not automatically be treated as a pipeline failure. The objective is to preserve source information, identify exceptions and document their impact.

## 2. Data Quality Approach

The validation strategy focuses on several dimensions of data quality.

| Dimension | Objective | Example validation |
|---|---|---|
| Completeness | Identify missing required information | Null checks on identifiers and required fields |
| Uniqueness | Ensure records respect their expected grain | Duplicate primary and composite key checks |
| Validity | Confirm values have expected types and formats | Data type conversion and validation |
| Referential integrity | Ensure relationships resolve correctly | Foreign key orphan checks |
| Consistency | Ensure related datasets agree where expected | Source-to-target reconciliation |
| Cardinality | Prevent unintended record multiplication | Before-and-after join row counts |
| Traceability | Preserve the ability to identify source records | Ingestion metadata and retained source identifiers |

The project uses a combination of:

- Transformation-level validation flags.
- Lakeflow Spark Declarative Pipelines expectations.
- Structural and key-integrity checks.
- Referential integrity checks.
- Join-cardinality validation.
- Source-to-target reconciliation.

The checks were performed during the layer implementations and Gold integration review.

The current validation results describe completed pipeline execution and validation checks. A fully automated testing framework and scheduled quality monitoring are future engineering work.

## 3. Bronze Layer Validation

The Bronze layer contains all nine source datasets ingested into Delta tables.

Validation included:

- Successful ingestion of all nine source datasets.
- Preservation of original source fields.
- Addition of ingestion metadata.
- Corrupt-record inspection.

The following ingestion metadata is retained:

- `ingestion_timestamp`
- `source_file`

The corrupt-record inspection returned zero records in `_corrupt_record`.

The Bronze layer is intended to preserve the source representation rather than apply extensive business transformations.

The current implementation does not generate a `batch_id`. Persistent batch tracking and incremental file processing are outside the current project scope.

## 4. Silver Layer Validation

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

Silver is implemented using PySpark and Lakeflow Spark Declarative Pipelines. Table definitions are registered from shared configuration, and the pipeline applies table-specific quality expectations.

### 4.1 Transformation validation

The Silver transformations include:

- Explicit output schema definition.
- Trimming string columns.
- Conversion of empty strings to nulls.
- Configured uppercase and lowercase normalization.
- Controlled conversion of numeric columns.
- Controlled conversion of timestamp columns.
- Missing-value flag generation.
- Invalid-conversion flag generation.
- Order lifecycle timestamp consistency checks.
- Geolocation coordinate range checks.
- Geolocation duplicate removal.
- Final schema alignment.

The transformations distinguish missing values from invalid conversions. A missing value is absent in the source representation, whereas an invalid conversion is a non-empty source value that cannot be converted to the configured target type.

Invalid conversion flags are generated for configured numeric and timestamp fields. These flags allow invalid source values to be identified without requiring the entire record to be removed.

The order transformation also creates chronology flags for selected lifecycle timestamps:

- `flag_approval_before_purchase`
- `flag_carrier_before_approval`
- `flag_customer_before_carrier`

These flags identify unexpected timestamp ordering when the relevant timestamps are present. Missing timestamps are handled separately and are not treated as evidence of an invalid chronology.

Geolocation validation includes range checks for latitude and longitude:

- `flag_invalid_latitude`
- `flag_invalid_longitude`

### 4.2 Primary-key validation

Primary-key validation is configured using the key columns defined for each table in the Silver configuration.

The validation process adds:

- `flag_missing_primary_key`
- `flag_duplicate_primary_key`

A missing primary key is identified when one or more configured key components are null.

Duplicate-key detection uses a window partitioned by the configured key columns. Records sharing the same complete key combination are flagged as duplicates.

Missing-key records are flagged separately and are not classified as ordinary duplicate-key records.

These checks make key-quality issues visible in the Silver output. They do not automatically delete duplicate-key records from the affected datasets.

Geolocation is handled separately because its configured deduplication columns represent a composite geographic identity rather than a conventional primary key.

### 4.3 Geolocation deduplication

The geolocation transformation removes exact duplicate combinations using the configured columns:

- `geolocation_zip_code_prefix`
- `geolocation_lat`
- `geolocation_lng`
- `geolocation_city`
- `geolocation_state`

This removes repeated copies of the same configured geographic record.

It does not imply that every repeated ZIP prefix is removed. Different coordinates, cities or states remain distinct combinations.

For the other Silver tables, duplicate primary keys are flagged for validation rather than automatically removed.

### 4.4 Schema alignment

Each Silver dataset has an explicit schema defined in the Silver schema module.

After transformations and validation, the pipeline selects the fields defined by that schema.

This ensures that the published Silver tables have a predictable structure and prevents intermediate or additional columns from becoming part of the final output.

Schema projection is a column-level operation. It should not be confused with record deduplication: removing an intermediate column does not remove duplicate rows.

### 4.5 Quality expectations

Silver quality rules are maintained in a static table-specific registry. Each table has three categories:

- `warn_rules`
- `drop_rules`
- `fail_rules`

These categories are applied using Lakeflow expectations:

| Category | Behavior |
|---|---|
| Warning expectations | Record violations for observability without removing the row |
| Drop expectations | Remove records that violate the configured condition |
| Fail expectations | Fail the pipeline when the configured condition is violated |

The current quality registry defines warning rules for the configured Silver quality checks. The drop and fail rule dictionaries are currently empty.

Consequently, the current Silver implementation primarily records quality violations rather than automatically dropping records or failing the pipeline because of those rules.

The warning rules cover the applicable checks for:

- Primary-key presence.
- Primary-key uniqueness.
- Invalid numeric and timestamp conversions.
- Order lifecycle timestamp chronology.
- Geolocation latitude and longitude validity.

The exact checks vary by table according to its configured fields and transformation requirements.

### 4.6 Silver validation scope and limitations

The current Silver implementation provides structural and record-level validation, but it should not be interpreted as a complete business-rule validation framework.

For example, a successful numeric cast establishes that a value can be represented as the configured numeric type. It does not necessarily establish that the value is reasonable from a business perspective.

Likewise, a duplicate primary-key flag identifies repeated keys but does not determine which record should be retained.

Further business-specific rules, such as acceptable price ranges, valid payment conditions or more extensive lifecycle constraints, could be introduced if justified by downstream analytical requirements.

The Silver quality flags provide a foundation for that work without silently modifying the source information.

## 5. Gold Pipeline and Validation

The Gold layer is implemented within the same Lakeflow Spark Declarative Pipeline as Bronze and Silver.

It consumes the Silver datasets and registers five dimensions and three fact tables.

The Gold implementation separates transformation logic, validation logic, schemas, dataset configuration and pipeline registration into supporting modules.

### 5.1 Gold transformation validation

The Gold transformations include:

- Construction of dimension tables from Silver datasets.
- Deterministic surrogate key generation for applicable dimensions.
- Construction of the shared geography dimension.
- Product category enrichment through a left join.
- Customer and seller dimension lookups.
- Date dimension generation and role-playing date key resolution.
- Fact table construction at the configured business grains.
- Foreign key resolution between facts and dimensions.
- Preservation of source identifiers and relevant source attributes.

The transformations use separate logic for dimensions and facts while sharing reusable validation and transformation helpers where appropriate.

The expected grains are:

| Table | Expected grain |
|---|---|
| `dim_customers` | One row per `customer_unique_id` |
| `dim_geography` | One row per ZIP prefix, city and state combination |
| `dim_products` | One row per `product_id` |
| `dim_sellers` | One row per `seller_id` |
| `dim_date` | One row per calendar date |
| `fact_orders` | One row per `order_id` |
| `fact_order_items` | One row per `order_id` and `order_item_id` |
| `fact_payments` | One row per `order_id` and `payment_sequential` |

The transformations use left joins for dimension lookups where retaining the source fact record is important. Missing or invalid references are then exposed through validation flags rather than silently removing source records.

### 5.2 Gold validation architecture

Gold validation is implemented separately from the final published output.

Each Gold dataset has two registered stages:

1. A temporary validation view.
2. A final materialized view.

The temporary validation view:

- Reads the relevant Silver sources and Gold dependencies.
- Applies the dataset transformation.
- Generates validation flags.
- Applies the configured Lakeflow quality expectations.

The final materialized view reads the temporary validation view and selects only the columns defined by the corresponding Gold schema.

This separation allows expectations to evaluate the validation flags while keeping technical validation columns out of the final Gold tables.

Temporary validation views are intermediate pipeline datasets. They are not additional persisted business tables in the Gold dimensional model.

### 5.3 Gold quality rule configuration

Gold quality rules are maintained in a central registry.

Each dataset has three categories:

- `warn_rules`
- `drop_rules`
- `fail_rules`

The categories correspond to Lakeflow expectation behavior:

| Category | Behavior |
|---|---|
| Warning expectations | Record violations without removing the row |
| Drop expectations | Remove records that violate the configured condition |
| Fail expectations | Fail the pipeline when the configured condition is violated |

The validation functions generate boolean flag columns, and the expectation expressions evaluate those flags.

Examples of the checks implemented for Gold include:

**Dimensions**

- Missing dimension business keys.
- Duplicate dimension business keys or surrogate keys.
- Missing or invalid geography references.
- Missing or invalid date dimension keys.

**`fact_orders`**

- Missing order and customer identifiers.
- Missing customer and customer-geography surrogate keys.
- Duplicate order identifiers.
- Orphan customer and geography references.
- Missing date keys where the corresponding source timestamp is present.
- Date keys that do not resolve to the shared date dimension.

**`fact_order_items`**

- Missing order and item identifiers.
- Missing product and seller surrogate keys.
- Duplicate composite order-item grain.
- Orphan product and seller references.

**`fact_payments`**

- Missing order and payment identifiers.
- Missing payment values.
- Duplicate composite payment grain.
- Payment records referencing an order that does not exist in `fact_orders`.

The current fact validation rules are configured as warnings. This preserves records while making quality issues observable. Drop and fail behavior is not used to automatically remove or reject fact records.

The dimension registry also maintains separate warning, drop and fail categories according to its configured rules.

The exact behavior of an expectation depends on the category in which it is configured. A warning expectation does not prevent an invalid record from reaching the final materialized view.

### 5.4 Validation flags and final schemas

Validation flags are intermediate technical columns.

They are required by the expectations but are not part of the published dimensional model.

The final materialized view selects the configured Gold schema, ensuring that:

- Validation flags do not appear in the final tables.
- Intermediate join columns are not exposed.
- Output columns remain consistent with the Gold schema definitions.

This is a separation between quality observability and the analytical data model, rather than a method of removing invalid records.

### 5.5 Gold validation scope and limitations

The Gold expectation registry provides pipeline-level quality checks for the configured structural and referential conditions.

It does not replace independent integration checks.

In particular:

- A successful pipeline update does not, by itself, prove that all business relationships are correct.
- A warning expectation does not remove invalid records.
- A successful foreign key check does not prove that the underlying business attributes are semantically correct.
- A successful join does not automatically prove that financial measures reconcile across different business processes.

For these reasons, the Gold layer is also validated through separate post-persistence checks, including key uniqueness, orphan-record checks, join cardinality and source-to-target reconciliation.

## 6. Gold Structural Validation

All eight Gold tables were persisted as Delta tables and validated after writing.

### 6.1 Table volumes

| Table | Expected grain | Rows |
|---|---|---:|
| `dim_geography` | ZIP prefix, city, state | 15,249 |
| `dim_customers` | `customer_unique_id` | 96,096 |
| `dim_products` | `product_id` | 32,951 |
| `dim_sellers` | `seller_id` | 3,095 |
| `dim_date` | Calendar date | 800 |
| `fact_orders` | `order_id` | 99,441 |
| `fact_order_items` | `order_id`, `order_item_id` | 112,650 |
| `fact_payments` | `order_id`, `payment_sequential` | 103,886 |

### 6.2 Key uniqueness and completeness

Validation was performed against the expected business or composite grain of each table.

Results included:

- `dim_geography`: 15,249 rows and 15,249 distinct geographic combinations.
- `dim_customers`: 96,096 rows with unique customer identifiers and surrogate keys.
- `dim_products`: 32,951 rows with unique product identifiers.
- `dim_sellers`: 3,095 rows with unique seller identifiers.
- `dim_date`: 800 rows with 800 distinct dates and date keys.
- `fact_orders`: 99,441 rows with 99,441 distinct order identifiers.
- `fact_order_items`: 112,650 rows with 112,650 distinct composite keys.
- `fact_payments`: 103,886 rows with 103,886 distinct composite keys.

Required identifiers and surrogate keys were checked for nulls.

Hash-based surrogate keys were also validated against their expected inputs.

### 6.3 Dimension lookup coverage

Dimension lookup coverage was checked before persisting the fact tables.

| Lookup | Missing references |
|---|---:|
| Order customer → `dim_customers` | 0 |
| Order customer geography → `dim_geography` | 0 |
| Order-item product → `dim_products` | 0 |
| Order-item seller → `dim_sellers` | 0 |
| Seller geography → `dim_geography` | 0 |

All required dimension lookups resolved successfully.

### 6.4 Null date keys

The following missing date key counts were observed in `fact_orders`:

| Date key | Missing keys |
|---|---:|
| `purchase_date_sk` | 0 |
| `approval_date_sk` | 160 |
| `carrier_date_sk` | 1,783 |
| `delivery_date_sk` | 2,965 |
| `estimated_delivery_date_sk` | 0 |

These missing key counts matched the corresponding null timestamp counts in the Silver source.

Therefore, they represent missing source timestamps rather than failed date dimension lookups.

The null values were intentionally preserved. No artificial date keys were introduced.

## 7. Referential Integrity and Join Cardinality

### 7.1 Foreign key validation

Eleven relationships were checked using orphan-record validation.

| Relationship | Orphan records |
|---|---:|
| `fact_orders.customer_sk` → `dim_customers` | 0 |
| `fact_orders.customer_geography_sk` → `dim_geography` | 0 |
| `fact_orders.purchase_date_sk` → `dim_date` | 0 |
| `fact_orders.approval_date_sk` → `dim_date` | 0 |
| `fact_orders.carrier_date_sk` → `dim_date` | 0 |
| `fact_orders.delivery_date_sk` → `dim_date` | 0 |
| `fact_orders.estimated_delivery_date_sk` → `dim_date` | 0 |
| `fact_order_items.product_sk` → `dim_products` | 0 |
| `fact_order_items.seller_sk` → `dim_sellers` | 0 |
| `fact_payments.order_id` → `fact_orders.order_id` | 0 |
| `dim_sellers.geography_sk` → `dim_geography` | 0 |

All eleven relationships passed.

### 7.2 Join cardinality validation

Dimension and fact joins were also tested to identify unintended row multiplication.

| Join scenario | Original rows | Joined rows |
|---|---:|---:|
| Orders with customer, geography and five date roles | 99,441 | 99,441 |
| Order items with products and sellers | 112,650 | 112,650 |
| Payments with orders | 103,886 | 103,886 |
| Sellers with geography | 3,095 | 3,095 |

All four tested join scenarios preserved their original record counts.

This confirms that the tested relationships did not introduce unintended row multiplication.

## 8. Source-to-Target Reconciliation

Source-to-target reconciliation was performed to confirm that the Gold transformations preserved important record counts and financial measures.

### 8.1 Order items

The Silver `order_items` source and Gold `fact_order_items` were compared.

Validation results:

- Source records: 112,650.
- Gold records: 112,650.
- Distinct composite keys: 112,650.
- Sum of `price`: matched exactly.
- Sum of `freight_value`: matched exactly.

No financial differences were introduced by the Gold transformation.

### 8.2 Payments

The Silver `order_payments` source and Gold `fact_payments` were compared.

Validation results:

- Source records: 103,886.
- Gold records: 103,886.
- Distinct composite keys: 103,886.
- Sum of `payment_value`: matched exactly.

No payment records or payment value totals were lost during Gold transformation.

### 8.3 Orders

The Silver `orders` source and Gold `fact_orders` were compared at the order grain.

Validation results:

- Source records: 99,441.
- Gold records: 99,441.
- Distinct order identifiers: 99,441.

The order-level source records were retained.

## 9. Known Source Data Issues

The following observations were identified during profiling and cross-fact reconciliation.

These are documented source-data exceptions. They were not silently corrected or removed from the Gold model.

### 9.1 Orders without order items

There are 775 orders in `fact_orders` without corresponding records in `fact_order_items`.

Order status breakdown:

| Order status | Count |
|---|---:|
| Unavailable | 603 |
| Canceled | 164 |
| Created | 5 |
| Invoiced | 2 |
| Shipped | 1 |
| **Total** | **775** |

Most of these orders are unavailable or canceled.

However, a small number have other statuses, including one shipped order.

These records are retained in the order fact because the existence of an order record should not depend on the presence of order-item records.

The absence of items is documented rather than treated as a reason to discard the order.

### 9.2 Orders without payment records

One delivered order has no corresponding record in the source payment dataset.

The order is:

`bfbd0f9bdef84302105ad712db648a6c`

Its order-item values are:

| Measure | Amount |
|---|---:|
| Item total | R$134.97 |
| Freight total | R$8.49 |

The source payment table contains no corresponding payment records for this order.

This was verified against the Silver `order_payments` dataset.

The order remains in `fact_orders`. No artificial payment record is generated.

### 9.3 Payment reconciliation differences

A per-order reconciliation compared:

`SUM(payment_value)`

against:

`SUM(price) + SUM(freight_value)`

Payments and order items were aggregated independently to the order grain before being joined.

This was necessary to avoid multiplying financial values when an order contains multiple items and multiple payment records.

The reconciliation covered:

- 98,665 orders with both item and payment records.
- A difference threshold greater than R$0.01.

Results:

| Observation | Count |
|---|---:|
| Payment total higher than item and freight total | 264 |
| Payment total lower than item and freight total | 39 |
| **Total differences** | **303** |

Additional observations:

- 299 differences occurred in delivered orders.
- 2 occurred in shipped orders.
- 2 occurred in canceled orders.
- Maximum absolute difference: R$182.81.
- The largest payment-lower discrepancy had a magnitude of R$51.62.

The direction of the discrepancy is not, by itself, evidence of an incorrect payment or financial misconduct.

Differences may require further investigation into payment processing, installments, payment types, refunds or source-system behavior.

The current project does not apply adjustments or imputation to force these amounts to balance.

The original item and payment facts are preserved independently.

### 9.4 Product category completeness

The product dimension contains 32,951 products.

Profiling identified:

- 610 products without an assigned category.
- Two distinct non-null Portuguese category values without English translations:
  - `pc_gamer`
  - `portateis_cozinha_e_preparadores_de_alimentos`

These values are preserved in the dimension.

The category translation is performed using a left join, ensuring that missing translations do not remove products.

### 9.5 Geographic coverage

The geolocation source does not contain exact matches for every customer and seller geographic combination.

Profiling identified:

- 176 distinct customer geographic combinations without an exact geolocation match.
- 135 distinct seller geographic combinations without an exact geolocation match.

An exact match here means the combination of ZIP prefix, city and state.

This should not be confused with missing geographic dimension records.

`dim_geography` is built from customer and seller geographic combinations, so all valid source combinations can be represented even when the geolocation source does not contain an exact coordinate match.

The dimension represents geographic identity, while the geolocation dataset provides coordinate information.

These are related but different concepts.

## 10. Future Data Quality and Anomaly Analysis

The source-data findings provide opportunities for additional analytical work.

They are not currently treated as reasons to alter the Gold model.

### 10.1 Payment reconciliation dashboard

A future dashboard could analyze payment discrepancies by:

- Difference amount and direction.
- Payment type.
- Installment count.
- Order status.
- Purchase date or period.
- Number of order items.
- Whether the order has one or multiple payment records.

This could help identify patterns and prioritize further investigation.

### 10.2 Missing-record monitoring

Potential future checks include:

- Orders without order items.
- Delivered orders without payment records.
- Orders with unexpected combinations of status and missing lifecycle timestamps.
- Changes in the frequency of these exceptions across source deliveries.

### 10.3 Completeness monitoring

Further analysis could track:

- Products without categories.
- Categories without translations.
- Geographic combinations without exact geolocation matches.
- Changes in missing-value rates across future source deliveries.

### 10.4 Automated quality controls

Future engineering work could turn selected validation checks into automated pipeline expectations or tests.

Potential controls include:

- Unique key expectations.
- Required identifier checks.
- Referential integrity checks.
- Source-to-target record count comparisons.
- Financial measure reconciliation.
- Threshold-based anomaly alerts.

The current project has implemented Silver and Gold pipeline expectations for selected record-level checks and completed the documented Gold structural and integration validation checks. Scheduled monitoring and a fully automated testing framework are not yet implemented.

## 11. Validation Status and Limitations

The completed Silver layer provides explicit schemas, configured transformations, data quality flags and pipeline expectations for selected quality conditions.

The completed Gold layer has passed its documented structural and integration validation:

- Expected grains and row counts verified.
- Required keys checked for nulls and duplicates.
- Deterministic surrogate key generation validated.
- Dimension lookup coverage confirmed.
- Eleven foreign key relationships passed orphan-record checks.
- Four join cardinality scenarios preserved row counts.
- Source-to-Gold item and payment totals reconciled.
- Gold pipeline execution completed successfully with its configured validation stages.

Known source-data exceptions remain documented and preserved.

The current validation represents checks performed against the available historical Olist snapshot. It does not establish how the model will behave under future incremental deliveries, changing source records or production scheduling.

The Silver expectation registry currently uses warning rules for its configured checks. Drop and fail rules are defined as separate categories but are not currently populated.

Gold uses a separate expectation registry with dataset-specific warning, drop and fail categories. The fact quality rules currently use warning behavior so that source records are retained while validation issues remain observable.

The current Silver and Gold checks also do not represent a complete set of business-specific validity rules. For example, successful numeric conversion does not automatically establish that a value is within an acceptable business range.

Pipeline expectations are not a replacement for independent integration validation. The separate reconciliation and cardinality checks are necessary to verify that the modeled data preserves the intended business grains and measures.

The project does not currently include a dedicated automated test suite, scheduled quality monitoring or automated alerting.

## 12. Future Work

Planned improvements include:

- Additional automated data quality tests.
- Further pipeline expectations and failure handling where justified.
- Incremental source-to-target reconciliation.
- Monitoring of source-data anomaly rates.
- Payment reconciliation and anomaly analysis dashboard.
- Operational quality metrics and alerting.
- Additional business-specific validity checks.

The goal is to evolve from one-time validation of a historical dataset towards repeatable, observable data quality controls.
