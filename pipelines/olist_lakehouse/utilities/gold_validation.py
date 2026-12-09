# utilities/gold_validation.py

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# GOLD QUALITY RULES
# ============================================================

GOLD_QUALITY_RULES = {

    # --------------------------------------------------------
    # DIMENSIONS
    # --------------------------------------------------------

    "dim_geography": {
        "warn_rules": {
            "geography_sk_present":
                "NOT flag_missing_geography_sk",

            "geography_sk_unique":
                "NOT flag_duplicate_geography_sk",

            "geography_sk_valid":
                "NOT flag_invalid_geography_sk",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "dim_customers": {
        "warn_rules": {
            "customer_unique_id_present":
                "NOT flag_missing_customer_unique_id",

            "customer_sk_present":
                "NOT flag_missing_customer_sk",

            "customer_sk_unique":
                "NOT flag_duplicate_customer_sk",

            "customer_sk_valid":
                "NOT flag_invalid_customer_sk",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "dim_products": {
        "warn_rules": {
            "product_id_present":
                "NOT flag_missing_product_id",

            "product_sk_present":
                "NOT flag_missing_product_sk",

            "product_sk_unique":
                "NOT flag_duplicate_product_sk",

            "product_sk_valid":
                "NOT flag_invalid_product_sk",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "dim_sellers": {
        "warn_rules": {
            "seller_id_present":
                "NOT flag_missing_seller_id",

            "seller_sk_present":
                "NOT flag_missing_seller_sk",

            "seller_sk_unique":
                "NOT flag_duplicate_seller_sk",

            "seller_sk_valid":
                "NOT flag_invalid_seller_sk",

            "geography_reference_present":
                "NOT flag_missing_geography_reference",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "dim_date": {
        "warn_rules": {
            "date_present":
                "NOT flag_missing_date",

            "date_sk_present":
                "NOT flag_missing_date_sk",

            "date_sk_unique":
                "NOT flag_duplicate_date_sk",

            "date_sk_valid":
                "NOT flag_invalid_date_sk",
        },
        "drop_rules": {},
        "fail_rules": {},
    },


    # --------------------------------------------------------
    # FACTS
    # --------------------------------------------------------

    "fact_orders": {
        "warn_rules": {
            "order_id_present":
                "NOT flag_missing_order_id",

            "order_id_unique":
                "NOT flag_duplicate_order_id",

            "customer_id_present":
                "NOT flag_missing_customer_id",

            "customer_reference_present":
                "NOT flag_missing_customer_sk",

            "customer_reference_valid":
                "NOT flag_orphan_customer_sk",

            "customer_geography_reference_valid":
                "NOT flag_orphan_customer_geography_sk",

            "purchase_date_reference_valid":
                "NOT flag_orphan_purchase_date_sk",

            "approval_date_reference_valid":
                "NOT flag_orphan_approval_date_sk",

            "carrier_date_reference_valid":
                "NOT flag_orphan_carrier_date_sk",

            "delivery_date_reference_valid":
                "NOT flag_orphan_delivery_date_sk",

            "estimated_delivery_date_reference_valid":
                "NOT flag_orphan_estimated_delivery_date_sk",

            "purchase_date_key_present":
                "NOT flag_missing_purchase_date_sk",

            "approval_date_key_present":
                "NOT flag_missing_approval_date_sk",

            "carrier_date_key_present":
                "NOT flag_missing_carrier_date_sk",

            "delivery_date_key_present":
                "NOT flag_missing_delivery_date_sk",

            "estimated_delivery_date_key_present":
                "NOT flag_missing_estimated_delivery_date_sk",
            
            "customer_geography_reference_present":
                "NOT flag_missing_customer_geography_sk",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "fact_order_items": {
        "warn_rules": {
            "order_id_present":
                "NOT flag_missing_order_id",

            "order_item_id_present":
                "NOT flag_missing_order_item_id",

            "order_item_grain_unique":
                "NOT flag_duplicate_order_item_key",

            "product_reference_present":
                "NOT flag_missing_product_sk",

            "product_reference_valid":
                "NOT flag_orphan_product_sk",

            "seller_reference_present":
                "NOT flag_missing_seller_sk",

            "seller_reference_valid":
                "NOT flag_orphan_seller_sk",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "fact_payments": {
        "warn_rules": {
            "order_id_present":
                "NOT flag_missing_order_id",

            "payment_sequential_present":
                "NOT flag_missing_payment_sequential",

            "payment_grain_unique":
                "NOT flag_duplicate_payment_key",

            "payment_value_present":
                "NOT flag_missing_payment_value",

            "order_reference_valid":
                "NOT flag_orphan_order_id",
        },
        "drop_rules": {},
        "fail_rules": {},
    },
}


# ============================================================
# SHARED VALIDATION HELPERS
# ============================================================

def _add_key_validation_flags(
    df: DataFrame,
    business_key_column: str,
    surrogate_key_column: str,
    expected_hash,
) -> DataFrame:
    """
    Add missing, duplicate and invalid surrogate-key flags.
    """

    duplicate_window = Window.partitionBy(
        surrogate_key_column
    )

    return (
        df
        .withColumn(
            f"flag_missing_{business_key_column}",
            F.col(business_key_column).isNull(),
        )
        .withColumn(
            f"flag_missing_{surrogate_key_column}",
            F.col(surrogate_key_column).isNull(),
        )
        .withColumn(
            f"flag_duplicate_{surrogate_key_column}",
            F.count("*").over(duplicate_window) > 1,
        )
        .withColumn(
            f"flag_invalid_{surrogate_key_column}",
            ~F.col(surrogate_key_column).eqNullSafe(
                expected_hash
            ),
        )
    )


def _add_reference_validation_flag(
    df: DataFrame,
    source_key: str,
    reference_df: DataFrame,
    reference_key: str,
    flag_name: str,
) -> DataFrame:
    """
    Flag non-null source keys that do not exist in a reference
    dataset.

    Distinct reference keys ensure this validation join does
    not multiply rows.
    """

    reference_alias = f"__reference_{flag_name}"

    reference_keys = (
        reference_df
        .select(
            F.col(reference_key).alias(reference_alias)
        )
        .filter(
            F.col(reference_alias).isNotNull()
        )
        .distinct()
    )

    return (
        df
        .join(
            reference_keys,
            F.col(source_key) == F.col(reference_alias),
            how="left",
        )
        .withColumn(
            flag_name,
            F.col(source_key).isNotNull()
            & F.col(reference_alias).isNull(),
        )
        .drop(reference_alias)
    )


def _add_duplicate_grain_flag(
    df: DataFrame,
    grain_columns: list[str],
    flag_name: str,
) -> DataFrame:
    """
    Flag rows that duplicate the specified fact grain.
    """

    duplicate_window = Window.partitionBy(
        *grain_columns
    )

    return df.withColumn(
        flag_name,
        F.count("*").over(duplicate_window) > 1,
    )


# ============================================================
# DIMENSION VALIDATION
# ============================================================

def _add_geography_validation_flags(
    df: DataFrame,
) -> DataFrame:
    """
    Validate the composite geography surrogate key.
    """

    expected_hash = F.sha2(
        F.to_json(
            F.struct(
                "zip_code_prefix",
                "city",
                "state",
            )
        ),
        256,
    )

    duplicate_window = Window.partitionBy(
        "geography_sk"
    )

    return (
        df
        .withColumn(
            "flag_missing_geography_sk",
            F.col("geography_sk").isNull(),
        )
        .withColumn(
            "flag_duplicate_geography_sk",
            F.count("*").over(duplicate_window) > 1,
        )
        .withColumn(
            "flag_invalid_geography_sk",
            ~F.col("geography_sk").eqNullSafe(
                expected_hash
            ),
        )
    )


def _add_date_validation_flags(
    df: DataFrame,
) -> DataFrame:
    """
    Validate date completeness and date surrogate keys.
    """

    expected_date_sk = F.date_format(
        F.col("date"),
        "yyyyMMdd",
    ).cast("int")

    duplicate_window = Window.partitionBy(
        "date_sk"
    )

    return (
        df
        .withColumn(
            "flag_missing_date",
            F.col("date").isNull(),
        )
        .withColumn(
            "flag_missing_date_sk",
            F.col("date_sk").isNull(),
        )
        .withColumn(
            "flag_duplicate_date_sk",
            F.count("*").over(duplicate_window) > 1,
        )
        .withColumn(
            "flag_invalid_date_sk",
            ~F.col("date_sk").eqNullSafe(
                expected_date_sk
            ),
        )
    )


def _validate_dimension(
    table_name: str,
    transformed_df: DataFrame,
) -> DataFrame:

    if table_name == "dim_geography":

        return _add_geography_validation_flags(
            transformed_df
        )

    elif table_name == "dim_customers":

        return _add_key_validation_flags(
            df=transformed_df,
            business_key_column="customer_unique_id",
            surrogate_key_column="customer_sk",
            expected_hash=F.sha2(
                F.col("customer_unique_id"),
                256,
            ),
        )

    elif table_name == "dim_products":

        return _add_key_validation_flags(
            df=transformed_df,
            business_key_column="product_id",
            surrogate_key_column="product_sk",
            expected_hash=F.sha2(
                F.col("product_id"),
                256,
            ),
        )

    elif table_name == "dim_sellers":

        df = _add_key_validation_flags(
            df=transformed_df,
            business_key_column="seller_id",
            surrogate_key_column="seller_sk",
            expected_hash=F.sha2(
                F.col("seller_id"),
                256,
            ),
        )

        return df.withColumn(
            "flag_missing_geography_reference",
            F.col("geography_sk").isNull(),
        )

    elif table_name == "dim_date":

        return _add_date_validation_flags(
            transformed_df
        )

    raise ValueError(
        f"Unknown Gold dimension: {table_name}"
    )


# ============================================================
# FACT VALIDATION
# ============================================================

def _validate_fact_orders(
    df: DataFrame,
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Validate fact_orders grain and its dimension references.
    """

    df = (
        df
        .withColumn(
            "flag_missing_order_id",
            F.col("order_id").isNull(),
        )
        .withColumn(
            "flag_missing_customer_id",
            F.col("customer_id").isNull(),
        )
        .withColumn(
            "flag_missing_customer_sk",
            F.col("customer_sk").isNull(),
        )
        .withColumn(
            "flag_missing_customer_geography_sk",
            F.col("customer_geography_sk").isNull(),
        )
    )

    df = _add_duplicate_grain_flag(
        df,
        ["order_id"],
        "flag_duplicate_order_id",
    )

    df = _add_reference_validation_flag(
        df,
        "customer_sk",
        source_data["dim_customers"],
        "customer_sk",
        "flag_orphan_customer_sk",
    )

    df = _add_reference_validation_flag(
        df,
        "customer_geography_sk",
        source_data["dim_geography"],
        "geography_sk",
        "flag_orphan_customer_geography_sk",
    )

    date_roles = [
        (
            "purchase",
            "order_purchase_timestamp",
            "purchase_date_sk",
        ),
        (
            "approval",
            "order_approved_at",
            "approval_date_sk",
        ),
        (
            "carrier",
            "order_delivered_carrier_date",
            "carrier_date_sk",
        ),
        (
            "delivery",
            "order_delivered_customer_date",
            "delivery_date_sk",
        ),
        (
            "estimated_delivery",
            "order_estimated_delivery_date",
            "estimated_delivery_date_sk",
        ),
    ]

    for role, timestamp_column, key_column in date_roles:

        df = df.withColumn(
            f"flag_missing_{role}_date_sk",
            F.col(timestamp_column).isNotNull()
            & F.col(key_column).isNull(),
        )

        df = _add_reference_validation_flag(
            df,
            key_column,
            source_data["dim_date"],
            "date_sk",
            f"flag_orphan_{role}_date_sk",
        )

    return df


def _validate_fact_order_items(
    df: DataFrame,
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Validate fact_order_items grain and dimension references.
    """

    df = (
        df
        .withColumn(
            "flag_missing_order_id",
            F.col("order_id").isNull(),
        )
        .withColumn(
            "flag_missing_order_item_id",
            F.col("order_item_id").isNull(),
        )
        .withColumn(
            "flag_missing_product_sk",
            F.col("product_sk").isNull(),
        )
        .withColumn(
            "flag_missing_seller_sk",
            F.col("seller_sk").isNull(),
        )
    )

    df = _add_duplicate_grain_flag(
        df,
        ["order_id", "order_item_id"],
        "flag_duplicate_order_item_key",
    )

    df = _add_reference_validation_flag(
        df,
        "product_sk",
        source_data["dim_products"],
        "product_sk",
        "flag_orphan_product_sk",
    )

    df = _add_reference_validation_flag(
        df,
        "seller_sk",
        source_data["dim_sellers"],
        "seller_sk",
        "flag_orphan_seller_sk",
    )

    return df


def _validate_fact_payments(
    df: DataFrame,
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Validate fact_payments grain and order references.
    """

    df = (
        df
        .withColumn(
            "flag_missing_order_id",
            F.col("order_id").isNull(),
        )
        .withColumn(
            "flag_missing_payment_sequential",
            F.col("payment_sequential").isNull(),
        )
        .withColumn(
            "flag_missing_payment_value",
            F.col("payment_value").isNull(),
        )
    )

    df = _add_duplicate_grain_flag(
        df,
        ["order_id", "payment_sequential"],
        "flag_duplicate_payment_key",
    )

    df = _add_reference_validation_flag(
        df,
        "order_id",
        source_data["fact_orders"],
        "order_id",
        "flag_orphan_order_id",
    )

    return df


# ============================================================
# MAIN VALIDATION DISPATCHER
# ============================================================

def validate_gold_dataframe(
    table_name: str,
    transformed_df: DataFrame,
    source_data: dict[str, DataFrame] | None = None,
) -> DataFrame:
    """
    Add table-specific Gold validation flags.

    Validation flags are temporary columns. The Gold pipeline
    selects only the configured final schema afterward.

    source_data is required for fact validation because fact
    foreign keys are checked against their referenced datasets.
    """

    if table_name.startswith("dim_"):

        return _validate_dimension(
            table_name,
            transformed_df,
        )

    if source_data is None:
        raise ValueError(
            f"source_data is required to validate Gold fact: {table_name}"
        )

    if table_name == "fact_orders":

        return _validate_fact_orders(
            transformed_df,
            source_data,
        )

    elif table_name == "fact_order_items":

        return _validate_fact_order_items(
            transformed_df,
            source_data,
        )

    elif table_name == "fact_payments":

        return _validate_fact_payments(
            transformed_df,
            source_data,
        )

    raise ValueError(
        f"Unknown Gold dataset: {table_name}"
    )