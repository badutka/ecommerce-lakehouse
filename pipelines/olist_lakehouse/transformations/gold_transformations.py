# transformations/gold_transformations.py

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _validate_columns(
    df: DataFrame,
    required_columns: list[str],
) -> None:
    """Raise an error if required columns are absent."""

    missing = set(required_columns) - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing required columns: {sorted(missing)}"
        )


def _transform_geography(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build geography from distinct customer and seller
    zip-code/city/state combinations.
    """

    customers = source_data["customers"]
    sellers = source_data["sellers"]

    customer_geography = customers.select(
        F.col("customer_zip_code_prefix").alias(
            "zip_code_prefix"
        ),
        F.col("customer_city").alias("city"),
        F.col("customer_state").alias("state"),
    )

    seller_geography = sellers.select(
        F.col("seller_zip_code_prefix").alias(
            "zip_code_prefix"
        ),
        F.col("seller_city").alias("city"),
        F.col("seller_state").alias("state"),
    )

    geography = (
        customer_geography
        .unionByName(seller_geography)
        .distinct()
    )

    # Preserve the original deterministic composite hash.
    return geography.withColumn(
        "geography_sk",
        F.sha2(
            F.to_json(
                F.struct(
                    "zip_code_prefix",
                    "city",
                    "state",
                )
            ),
            256,
        ),
    )


def _transform_customers(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build one customer dimension row per customer_unique_id.
    """

    customers = source_data["customers"]

    customer_dimension = (
        customers
        .select("customer_unique_id")
        .distinct()
        .withColumn(
            "customer_sk",
            F.sha2(
                F.col("customer_unique_id"),
                256,
            ),
        )
    )

    return customer_dimension


def _transform_products(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Enrich products with English category translations.

    A left join preserves products without a translation.
    """

    products = source_data["products"]
    category_translation = source_data[
        "category_translation"
    ]

    product_dimension = (
        products.alias("p")
        .join(
            category_translation.alias("t"),
            F.col("p.product_category_name")
            == F.col("t.product_category_name"),
            how="left",
        )
        .select(
            F.col("p.product_id"),
            F.col("p.product_category_name"),
            F.col("t.product_category_name_english"),
            F.col("p.product_name_lenght").alias(
                "product_name_length"
            ),
            F.col("p.product_description_lenght").alias(
                "product_description_length"
            ),
            F.col("p.product_photos_qty"),
            F.col("p.product_weight_g"),
            F.col("p.product_length_cm"),
            F.col("p.product_height_cm"),
            F.col("p.product_width_cm"),
        )
        .withColumn(
            "product_sk",
            F.sha2(
                F.col("product_id"),
                256,
            ),
        )
    )

    return product_dimension


def _transform_sellers(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build seller dimension and link sellers to geography.

    Exact zip-code/city/state matching is retained.
    Unmatched geography references remain NULL.
    """

    sellers = source_data["sellers"]
    geography = source_data["geography"]

    seller_source = sellers.alias("s")
    geography_source = geography.alias("g")

    seller_dimension = (
        seller_source
        .join(
            geography_source,
            (
                F.col("s.seller_zip_code_prefix")
                == F.col("g.zip_code_prefix")
            )
            & (
                F.col("s.seller_city")
                == F.col("g.city")
            )
            & (
                F.col("s.seller_state")
                == F.col("g.state")
            ),
            how="left",
        )
        .select(
            F.col("s.seller_id").alias("seller_id"),
            F.col("g.geography_sk").alias("geography_sk"),
        )
        .withColumn(
            "seller_sk",
            F.sha2(
                F.col("seller_id"),
                256,
            ),
        )
    )

    return seller_dimension


def _transform_date(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build a continuous date dimension from the minimum
    to maximum date found across the five order date columns.
    """

    orders = source_data["orders"]

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    _validate_columns(
        orders,
        date_columns,
    )

    date_frames = [
        orders.select(
            F.to_date(
                F.col(column_name)
            ).alias("date")
        ).filter(
            F.col("date").isNotNull()
        )
        for column_name in date_columns
    ]

    date_values = reduce(
        lambda left, right: left.unionByName(right),
        date_frames,
    )

    date_bounds = date_values.agg(
        F.min("date").alias("min_date"),
        F.max("date").alias("max_date"),
    )

    # Generate every calendar date in the range.
    date_dimension = date_bounds.select(
        F.explode(
            F.sequence(
                F.col("min_date"),
                F.col("max_date"),
                F.expr("INTERVAL 1 DAY"),
            )
        ).alias("date")
    )

    date_dimension = (
        date_dimension
        .withColumn(
            "date_sk",
            F.date_format(
                F.col("date"),
                "yyyyMMdd",
            ).cast("int"),
        )
        .withColumn(
            "year",
            F.year("date").cast("int"),
        )
        .withColumn(
            "quarter",
            F.quarter("date").cast("int"),
        )
        .withColumn(
            "month",
            F.month("date").cast("int"),
        )
        .withColumn(
            "month_name",
            F.date_format("date", "MMMM"),
        )
        .withColumn(
            "day_of_month",
            F.dayofmonth("date").cast("int"),
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("date").cast("int"),
        )
        .withColumn(
            "day_name",
            F.date_format("date", "EEEE"),
        )
        .withColumn(
            "week_of_year",
            F.weekofyear("date").cast("int"),
        )
        .withColumn(
            "is_weekend",
            F.dayofweek("date").isin(1, 7),
        )
    )

    return date_dimension


def transform_gold_dataframe(
    table_name: str,
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Transform source DataFrames into their Gold dimension
    representation.

    Shared entry point with table-specific transformations.
    """

    transformations = {
        "dim_geography": _transform_geography,
        "dim_customers": _transform_customers,
        "dim_products": _transform_products,
        "dim_sellers": _transform_sellers,
        "dim_date": _transform_date,
    }

    if table_name not in transformations:
        raise ValueError(
            f"Unknown Gold dimension: {table_name}"
        )

    return transformations[table_name](source_data)