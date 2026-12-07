# utilities/gold_schemas.py

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DateType,
    BooleanType,
)


DIM_GEOGRAPHY_SCHEMA = StructType([
    StructField("geography_sk", StringType(), True),
    StructField("zip_code_prefix", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
])


DIM_CUSTOMERS_SCHEMA = StructType([
    StructField("customer_sk", StringType(), True),
    StructField("customer_unique_id", StringType(), True),
])


DIM_PRODUCTS_SCHEMA = StructType([
    StructField("product_sk", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_category_name", StringType(), True),
    StructField("product_category_name_english", StringType(), True),
    StructField("product_name_length", IntegerType(), True),
    StructField("product_description_length", IntegerType(), True),
    StructField("product_photos_qty", IntegerType(), True),
    StructField("product_weight_g", IntegerType(), True),
    StructField("product_length_cm", IntegerType(), True),
    StructField("product_height_cm", IntegerType(), True),
    StructField("product_width_cm", IntegerType(), True),
])


DIM_SELLERS_SCHEMA = StructType([
    StructField("seller_sk", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("geography_sk", StringType(), True),
])


DIM_DATE_SCHEMA = StructType([
    StructField("date_sk", IntegerType(), True),
    StructField("date", DateType(), True),
    StructField("year", IntegerType(), True),
    StructField("quarter", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("month_name", StringType(), True),
    StructField("day_of_month", IntegerType(), True),
    StructField("day_of_week", IntegerType(), True),
    StructField("day_name", StringType(), True),
    StructField("week_of_year", IntegerType(), True),
    StructField("is_weekend", BooleanType(), True),
])


GOLD_SCHEMAS = {
    "dim_geography": DIM_GEOGRAPHY_SCHEMA,
    "dim_customers": DIM_CUSTOMERS_SCHEMA,
    "dim_products": DIM_PRODUCTS_SCHEMA,
    "dim_sellers": DIM_SELLERS_SCHEMA,
    "dim_date": DIM_DATE_SCHEMA,
}