
# utilities/silver_validation.py

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from utilities.silver_config import SILVER_TABLES


# ============================================================
# SILVER DATA QUALITY RULES
# ============================================================

SILVER_QUALITY_RULES = {

    "orders": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
            "valid_order_purchase_timestamp": "NOT flag_invalid_order_purchase_timestamp",
            "valid_order_approved_at": "NOT flag_invalid_order_approved_at",
            "valid_order_delivered_carrier_date": "NOT flag_invalid_order_delivered_carrier_date",
            "valid_order_delivered_customer_date": "NOT flag_invalid_order_delivered_customer_date",
            "valid_order_estimated_delivery_date": "NOT flag_invalid_order_estimated_delivery_date",
            "valid_approval_chronology": (
                "flag_approval_before_purchase IS NULL "
                "OR NOT flag_approval_before_purchase"
            ),
            "valid_carrier_chronology": (
                "flag_carrier_before_approval IS NULL "
                "OR NOT flag_carrier_before_approval"
            ),
            "valid_customer_delivery_chronology": (
                "flag_customer_before_carrier IS NULL "
                "OR NOT flag_customer_before_carrier"
            ),
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "customers": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "products": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
            "valid_product_name_length": "NOT flag_invalid_product_name_lenght",
            "valid_product_description_length": "NOT flag_invalid_product_description_lenght",
            "valid_product_photos_qty": "NOT flag_invalid_product_photos_qty",
            "valid_product_weight": "NOT flag_invalid_product_weight_g",
            "valid_product_length": "NOT flag_invalid_product_length_cm",
            "valid_product_height": "NOT flag_invalid_product_height_cm",
            "valid_product_width": "NOT flag_invalid_product_width_cm",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "order_items": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
            "valid_order_item_id": "NOT flag_invalid_order_item_id",
            "valid_shipping_limit_date": "NOT flag_invalid_shipping_limit_date",
            "valid_price": "NOT flag_invalid_price",
            "valid_freight_value": "NOT flag_invalid_freight_value",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "order_payments": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
            "valid_payment_sequential": "NOT flag_invalid_payment_sequential",
            "valid_payment_installments": "NOT flag_invalid_payment_installments",
            "valid_payment_value": "NOT flag_invalid_payment_value",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "order_reviews": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
            "valid_review_score": "NOT flag_invalid_review_score",
            "valid_review_creation_date": "NOT flag_invalid_review_creation_date",
            "valid_review_answer_timestamp": "NOT flag_invalid_review_answer_timestamp",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "sellers": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "geolocation": {
        "warn_rules": {
            "valid_latitude": (
                "flag_invalid_latitude IS NULL OR NOT flag_invalid_latitude"
            ),
            "valid_longitude": (
                "flag_invalid_longitude IS NULL OR NOT flag_invalid_longitude"
            ),
        },
        "drop_rules": {},
        "fail_rules": {},
    },

    "product_category_name_translation": {
        "warn_rules": {
            "primary_key_present": "NOT flag_missing_primary_key",
            "primary_key_unique": "NOT flag_duplicate_primary_key",
        },
        "drop_rules": {},
        "fail_rules": {},
    },
}


# ============================================================
# PRIMARY KEY VALIDATION
# ============================================================

def _validate_columns(
    df: DataFrame,
    required_columns: list[str],
) -> None:
    """Raise an error if required columns are absent."""

    missing = set(required_columns) - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing validation columns: {sorted(missing)}"
        )


def add_primary_key_flags(
    df: DataFrame,
    table_name: str,
) -> DataFrame:
    """
    Add flags identifying missing and duplicate primary keys.

    Composite keys are supported.
    Duplicate records are flagged, not removed.
    Tables without configured primary keys are returned unchanged.
    """

    if table_name not in SILVER_TABLES:
        raise ValueError(
            f"Unknown Silver table: {table_name}"
        )

    key_columns = SILVER_TABLES[table_name].get("key_columns")

    if not key_columns:
        return df

    _validate_columns(df, key_columns)

    # Identify records with at least one missing key component.
    missing_key_condition = reduce(
        or_,
        [F.col(column).isNull() for column in key_columns],
    )

    df = df.withColumn(
        "flag_missing_primary_key",
        missing_key_condition,
    )

    # Count occurrences of each primary key.
    key_window = Window.partitionBy(
        *[F.col(column) for column in key_columns]
    )

    key_count = F.count(F.lit(1)).over(key_window)

    # Missing keys are not additionally classified as duplicates.
    df = df.withColumn(
        "flag_duplicate_primary_key",
        F.when(
            F.col("flag_missing_primary_key"),
            F.lit(False),
        ).otherwise(
            key_count > 1
        ),
    )

    return df


# ============================================================
# SILVER VALIDATION ENTRY POINT
# ===================r=========================================

def validate_silver_dataframe(
    table_name: str,
    df: DataFrame,
) -> DataFrame:
    """Apply validation flags to a transformed Silver DataFrame."""

    return add_primary_key_flags(df, table_name)
