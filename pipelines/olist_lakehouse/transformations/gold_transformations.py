# transformations/gold_transformations.py

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# ============================================================
# SHARED HELPERS
# ============================================================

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


# ============================================================
# DIMENSION TRANSFORMATIONS
# ============================================================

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

    return (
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

    return (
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

    return (
        sellers.alias("s")
        .join(
            geography.alias("g"),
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


# ============================================================
# FACT TRANSFORMATIONS
# ============================================================

def _transform_fact_orders(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build one fact row per order_id.

    Customer and date dimension lookups use left joins so
    orders and nullable dates are preserved.
    """

    orders = source_data["orders"]
    customers = source_data["customers"]

    dim_customers = source_data["dim_customers"]
    dim_geography = source_data["dim_geography"]
    dim_date = source_data["dim_date"]

    # --------------------------------------------------------
    # Customer lookup
    # --------------------------------------------------------

    customer_lookup = (
        customers.alias("c")
        .join(
            dim_customers.alias("dc"),
            F.col("c.customer_unique_id")
            == F.col("dc.customer_unique_id"),
            how="left",
        )
        .join(
            dim_geography.alias("dg"),
            (
                F.col("c.customer_zip_code_prefix")
                == F.col("dg.zip_code_prefix")
            )
            & (
                F.col("c.customer_city")
                == F.col("dg.city")
            )
            & (
                F.col("c.customer_state")
                == F.col("dg.state")
            ),
            how="left",
        )
        .select(
            F.col("c.customer_id"),
            F.col("dc.customer_sk"),
            F.col("dg.geography_sk").alias(
                "customer_geography_sk"
            ),
        )
    )

    # --------------------------------------------------------
    # Date lookups
    # --------------------------------------------------------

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
            "estimated",
            "order_estimated_delivery_date",
            "estimated_delivery_date_sk",
        ),
    ]

    _validate_columns(
        orders,
        [
            timestamp_column
            for _, timestamp_column, _ in date_roles
        ],
    )

    orders_with_dates = orders.select(
        "order_id",
        *[
            F.to_date(
                F.col(timestamp_column)
            ).alias(f"_{role}_date")
            for role, timestamp_column, _ in date_roles
        ],
    )

    for role, _, key_column in date_roles:

        date_lookup = dim_date.select(
            F.col("date").alias("_lookup_date"),
            F.col("date_sk").alias(key_column),
        )

        orders_with_dates = (
            orders_with_dates
            .join(
                date_lookup,
                F.col(f"_{role}_date")
                == F.col("_lookup_date"),
                how="left",
            )
            .drop("_lookup_date")
            .drop(f"_{role}_date")
        )

    # --------------------------------------------------------
    # Assemble fact
    # --------------------------------------------------------

    return (
        orders.alias("o")
        .join(
            customer_lookup.alias("cl"),
            F.col("o.customer_id")
            == F.col("cl.customer_id"),
            how="left",
        )
        .join(
            orders_with_dates.alias("od"),
            F.col("o.order_id")
            == F.col("od.order_id"),
            how="left",
        )
        .select(
            F.col("o.order_id"),
            F.col("o.customer_id"),
            F.col("cl.customer_sk"),
            F.col("cl.customer_geography_sk"),
            F.col("o.order_status"),
            F.col("od.purchase_date_sk"),
            F.col("od.approval_date_sk"),
            F.col("od.carrier_date_sk"),
            F.col("od.delivery_date_sk"),
            F.col("od.estimated_delivery_date_sk"),
            F.col("o.order_purchase_timestamp"),
            F.col("o.order_approved_at"),
            F.col("o.order_delivered_carrier_date"),
            F.col("o.order_delivered_customer_date"),
            F.col("o.order_estimated_delivery_date"),
        )
    )


def _transform_fact_order_items(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build one fact row per (order_id, order_item_id).

    Product and seller lookups use left joins to preserve
    every source order-item row.
    """

    order_items = source_data["order_items"]
    dim_products = source_data["dim_products"]
    dim_sellers = source_data["dim_sellers"]

    return (
        order_items.alias("oi")
        .join(
            dim_products.alias("p"),
            F.col("oi.product_id")
            == F.col("p.product_id"),
            how="left",
        )
        .join(
            dim_sellers.alias("s"),
            F.col("oi.seller_id")
            == F.col("s.seller_id"),
            how="left",
        )
        .select(
            F.col("oi.order_id"),
            F.col("oi.order_item_id"),
            F.col("oi.product_id"),
            F.col("p.product_sk"),
            F.col("oi.seller_id"),
            F.col("s.seller_sk"),
            F.col("oi.shipping_limit_date"),
            F.col("oi.price"),
            F.col("oi.freight_value"),
        )
    )


def _transform_fact_payments(
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Build one fact row per (order_id, payment_sequential).

    Payments remain at their original grain. The fact_orders
    dependency is used for validation, not joined here.
    """

    order_payments = source_data["order_payments"]

    return order_payments.select(
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    )


# ============================================================
# MAIN TRANSFORMATION DISPATCHER
# ============================================================

def transform_gold_dataframe(
    table_name: str,
    source_data: dict[str, DataFrame],
) -> DataFrame:
    """
    Shared entry point for Gold dimension and fact
    transformations.
    """

    transformations = {
        # Dimensions
        "dim_geography": _transform_geography,
        "dim_customers": _transform_customers,
        "dim_products": _transform_products,
        "dim_sellers": _transform_sellers,
        "dim_date": _transform_date,

        # Facts
        "fact_orders": _transform_fact_orders,
        "fact_order_items": _transform_fact_order_items,
        "fact_payments": _transform_fact_payments,
    }

    if table_name not in transformations:
        raise ValueError(
            f"Unknown Gold dataset: {table_name}"
        )

    return transformations[table_name](source_data)