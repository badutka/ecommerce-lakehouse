# utilities/gold_validation.py

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# GOLD QUALITY RULES
# ============================================================

GOLD_QUALITY_RULES = {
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
}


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


def validate_gold_dataframe(
    table_name: str,
    transformed_df: DataFrame,
) -> DataFrame:
    """
    Add table-specific Gold validation flags.

    Validation flags are temporary columns. The Gold pipeline
    selects only the configured final schema afterward.
    """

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