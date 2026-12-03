# transformations/silver_transformations.py

from functools import reduce
from operator import and_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utilities.silver_config import METADATA_COLUMNS, SILVER_TABLES
from utilities.silver_schemas import SILVER_SCHEMAS


# Missing-value flags for each Silver table.
MISSING_FLAGS = {
    "orders": {
        "order_id": "flag_missing_order_id",
        "customer_id": "flag_missing_customer_id",
    },
    "customers": {
        "customer_id": "flag_missing_customer_id",
        "customer_unique_id": "flag_missing_customer_unique_id",
        "customer_zip_code_prefix": "flag_missing_customer_zip_code_prefix",
        "customer_city": "flag_missing_customer_city",
        "customer_state": "flag_missing_customer_state",
    },
    "products": {
        "product_category_name": "flag_missing_product_category_name",
    },
    "order_items": {
        "order_id": "flag_missing_order_id",
        "order_item_id": "flag_missing_order_item_id",
        "product_id": "flag_missing_product_id",
        "seller_id": "flag_missing_seller_id",
        "shipping_limit_date": "flag_missing_shipping_limit_date",
        "price": "flag_missing_price",
        "freight_value": "flag_missing_freight_value",
    },
    "order_payments": {
        "order_id": "flag_missing_order_id",
        "payment_sequential": "flag_missing_payment_sequential",
        "payment_type": "flag_missing_payment_type",
        "payment_installments": "flag_missing_payment_installments",
        "payment_value": "flag_missing_payment_value",
    },
    "order_reviews": {
        "review_id": "flag_missing_review_id",
        "order_id": "flag_missing_order_id",
        "review_score": "flag_missing_review_score",
        "review_creation_date": "flag_missing_review_creation_date",
        "review_answer_timestamp": "flag_missing_review_answer_timestamp",
    },
    "sellers": {
        "seller_id": "flag_missing_seller_id",
        "seller_zip_code_prefix": "flag_missing_seller_zip_code_prefix",
        "seller_city": "flag_missing_seller_city",
        "seller_state": "flag_missing_seller_state",
    },
    "geolocation": {
        "geolocation_zip_code_prefix": "flag_missing_zip_code_prefix",
        "geolocation_lat": "flag_missing_latitude",
        "geolocation_lng": "flag_missing_longitude",
        "geolocation_city": "flag_missing_city",
        "geolocation_state": "flag_missing_state",
    },
    "product_category_name_translation": {
        "product_category_name": "flag_missing_product_category_name",
        "product_category_name_english": (
            "flag_missing_product_category_name_english"
        ),
    },
}


def _validate_columns(df: DataFrame, required_columns: list[str]) -> None:
    """Raise an error if required columns are absent."""
    missing = set(required_columns) - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing required columns: {sorted(missing)}"
        )


def _clean_strings(df: DataFrame) -> DataFrame:
    """Trim string columns and convert empty strings to NULL."""
    for field in df.schema.fields:
        column = field.name

        if (
            field.dataType.simpleString() == "string"
            and column not in METADATA_COLUMNS
            and column != "_corrupt_record"
        ):
            cleaned = F.trim(F.col(column))

            df = df.withColumn(
                column,
                F.when(cleaned == "", F.lit(None))
                .otherwise(cleaned),
            )

    return df


def _normalize_case(df: DataFrame, table_name: str) -> DataFrame:
    """Apply configured uppercase and lowercase transformations."""
    config = SILVER_TABLES[table_name]

    for column in config.get("uppercase_columns", []):
        df = df.withColumn(
            column,
            F.upper(F.col(column)),
        )

    for column in config.get("lowercase_columns", []):
        df = df.withColumn(
            column,
            F.lower(F.col(column)),
        )

    return df


def _add_missing_flags(df: DataFrame, table_name: str) -> DataFrame:
    """Create missing-value flags for configured columns."""
    flags = MISSING_FLAGS.get(table_name, {})

    for column, flag_name in flags.items():
        df = df.withColumn(
            flag_name,
            F.col(column).isNull(),
        )

    # Products: descriptive attributes are treated as a group.
    if table_name == "products":
        descriptive_columns = [
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
        ]

        physical_columns = [
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ]

        df = df.withColumn(
            "flag_missing_descriptive_attributes",
            reduce(
                lambda left, right: left | right,
                [F.col(c).isNull() for c in descriptive_columns],
            ),
        )

        df = df.withColumn(
            "flag_missing_physical_attributes",
            reduce(
                lambda left, right: left | right,
                [F.col(c).isNull() for c in physical_columns],
            ),
        )

    return df


def _cast_configured_columns(
    df: DataFrame,
    table_name: str,
) -> DataFrame:
    """Cast configured columns and flag values that fail conversion."""
    config = SILVER_TABLES[table_name]

    integer_columns = config.get("integer_columns", [])
    double_columns = config.get("double_columns", [])
    decimal_columns = config.get("decimal_columns", [])
    timestamp_columns = config.get("timestamp_columns", [])

    timestamp_format = config.get(
        "timestamp_format",
        "yyyy-MM-dd HH:mm:ss",
    )

    cast_columns = (
        [(c, "INT") for c in integer_columns]
        + [(c, "DOUBLE") for c in double_columns]
        + [(c, "DECIMAL(12,2)") for c in decimal_columns]
    )

    for column, data_type in cast_columns:
        original = F.col(column)

        converted = F.expr(
            f"try_cast(`{column}` AS {data_type})"
        )

        df = df.withColumn(
            f"flag_invalid_{column}",
            original.isNotNull() & converted.isNull(),
        ).withColumn(
            column,
            converted,
        )

    for column in timestamp_columns:
        original = F.col(column)

        converted = F.try_to_timestamp(
            original,
            F.lit(timestamp_format),
        )

        df = df.withColumn(
            f"flag_invalid_{column}",
            original.isNotNull() & converted.isNull(),
        ).withColumn(
            column,
            converted,
        )

    return df


def _transform_orders(df: DataFrame) -> DataFrame:
    """Check chronological consistency of order timestamps."""
    chronology_rules = {
        "flag_approval_before_purchase": (
            "order_approved_at",
            "order_purchase_timestamp",
        ),
        "flag_carrier_before_approval": (
            "order_delivered_carrier_date",
            "order_approved_at",
        ),
        "flag_customer_before_carrier": (
            "order_delivered_customer_date",
            "order_delivered_carrier_date",
        ),
    }

    for flag_name, (later_column, earlier_column) in chronology_rules.items():
        df = df.withColumn(
            flag_name,
            F.when(
                F.col(later_column).isNull()
                | F.col(earlier_column).isNull(),
                F.lit(None).cast("boolean"),
            ).otherwise(
                F.col(later_column) < F.col(earlier_column)
            ),
        )

    return df


def _transform_geolocation(df: DataFrame) -> DataFrame:
    """Flag coordinates outside valid geographic ranges and deduplicate."""
    df = df.withColumn(
        "flag_invalid_latitude",
        F.when(
            F.col("geolocation_lat").isNull(),
            F.lit(None).cast("boolean"),
        ).otherwise(
            (F.col("geolocation_lat") < -90)
            | (F.col("geolocation_lat") > 90)
        ),
    )

    df = df.withColumn(
        "flag_invalid_longitude",
        F.when(
            F.col("geolocation_lng").isNull(),
            F.lit(None).cast("boolean"),
        ).otherwise(
            (F.col("geolocation_lng") < -180)
            | (F.col("geolocation_lng") > 180)
        ),
    )

    deduplication_columns = SILVER_TABLES[
        "geolocation"
    ]["deduplication_columns"]

    return df.dropDuplicates(deduplication_columns)


def transform_silver_dataframe(
    table_name: str,
    bronze_df: DataFrame,
) -> DataFrame:
    """
    Transform a Bronze DataFrame into its Silver representation.

    Primary-key validation flags are deliberately excluded here.
    They are added later by validate_silver_dataframe().
    """
    if table_name not in SILVER_TABLES:
        raise ValueError(
            f"Unknown Silver table: {table_name}"
        )

    if table_name not in SILVER_SCHEMAS:
        raise ValueError(
            f"No Silver schema defined for: {table_name}"
        )

    df = bronze_df

    if "_corrupt_record" in df.columns:
        df = df.drop("_corrupt_record")

    df = _clean_strings(df)

    df = _normalize_case(df, table_name)

    df = _add_missing_flags(df, table_name)

    df = _cast_configured_columns(df, table_name)

    if table_name == "orders":
        df = _transform_orders(df)

    elif table_name == "geolocation":
        df = _transform_geolocation(df)

    expected_columns = SILVER_SCHEMAS[
        table_name
    ].fieldNames()

    validation_columns = {
        "flag_missing_primary_key",
        "flag_duplicate_primary_key",
    }

    transformation_columns = [
        column
        for column in expected_columns
        if column not in validation_columns
    ]

    _validate_columns(
        df,
        transformation_columns,
    )

    return df.select(*transformation_columns)
