# utilities/silver_schemas.py

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
    DoubleType,
    DecimalType,
    BooleanType,
)


# Shared metadata and validation fields
METADATA_FIELDS = [
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("source_file", StringType(), True),
]

PRIMARY_KEY_VALIDATION_FIELDS = [
    StructField("flag_missing_primary_key", BooleanType(), True),
    StructField("flag_duplicate_primary_key", BooleanType(), True),
]


ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", TimestampType(), True),
    StructField("order_approved_at", TimestampType(), True),
    StructField("order_delivered_carrier_date", TimestampType(), True),
    StructField("order_delivered_customer_date", TimestampType(), True),
    StructField("order_estimated_delivery_date", TimestampType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_order_id", BooleanType(), True),
    StructField("flag_missing_customer_id", BooleanType(), True),
    StructField("flag_approval_before_purchase", BooleanType(), True),
    StructField("flag_carrier_before_approval", BooleanType(), True),
    StructField("flag_customer_before_carrier", BooleanType(), True),

    StructField("flag_invalid_order_purchase_timestamp", BooleanType(), True),
    StructField("flag_invalid_order_approved_at", BooleanType(), True),
    StructField("flag_invalid_order_delivered_carrier_date", BooleanType(), True),
    StructField("flag_invalid_order_delivered_customer_date", BooleanType(), True),
    StructField("flag_invalid_order_estimated_delivery_date", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_unique_id", StringType(), True),
    StructField("customer_zip_code_prefix", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_state", StringType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_customer_id", BooleanType(), True),
    StructField("flag_missing_customer_unique_id", BooleanType(), True),
    StructField("flag_missing_customer_zip_code_prefix", BooleanType(), True),
    StructField("flag_missing_customer_city", BooleanType(), True),
    StructField("flag_missing_customer_state", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType(), True),
    StructField("product_category_name", StringType(), True),
    StructField("product_name_lenght", IntegerType(), True),
    StructField("product_description_lenght", IntegerType(), True),
    StructField("product_photos_qty", IntegerType(), True),
    StructField("product_weight_g", DoubleType(), True),
    StructField("product_length_cm", DoubleType(), True),
    StructField("product_height_cm", DoubleType(), True),
    StructField("product_width_cm", DoubleType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_product_category_name", BooleanType(), True),
    StructField("flag_missing_descriptive_attributes", BooleanType(), True),
    StructField("flag_missing_physical_attributes", BooleanType(), True),

    StructField("flag_invalid_product_name_lenght", BooleanType(), True),
    StructField("flag_invalid_product_description_lenght", BooleanType(), True),
    StructField("flag_invalid_product_photos_qty", BooleanType(), True),
    StructField("flag_invalid_product_weight_g", BooleanType(), True),
    StructField("flag_invalid_product_length_cm", BooleanType(), True),
    StructField("flag_invalid_product_height_cm", BooleanType(), True),
    StructField("flag_invalid_product_width_cm", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_item_id", IntegerType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("shipping_limit_date", TimestampType(), True),
    StructField("price", DecimalType(12, 2), True),
    StructField("freight_value", DecimalType(12, 2), True),

    *METADATA_FIELDS,

    StructField("flag_missing_order_id", BooleanType(), True),
    StructField("flag_missing_order_item_id", BooleanType(), True),
    StructField("flag_missing_product_id", BooleanType(), True),
    StructField("flag_missing_seller_id", BooleanType(), True),
    StructField("flag_missing_shipping_limit_date", BooleanType(), True),
    StructField("flag_missing_price", BooleanType(), True),
    StructField("flag_missing_freight_value", BooleanType(), True),

    StructField("flag_invalid_order_item_id", BooleanType(), True),
    StructField("flag_invalid_shipping_limit_date", BooleanType(), True),
    StructField("flag_invalid_price", BooleanType(), True),
    StructField("flag_invalid_freight_value", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


ORDER_PAYMENTS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("payment_sequential", IntegerType(), True),
    StructField("payment_type", StringType(), True),
    StructField("payment_installments", IntegerType(), True),
    StructField("payment_value", DecimalType(12, 2), True),

    *METADATA_FIELDS,

    StructField("flag_missing_order_id", BooleanType(), True),
    StructField("flag_missing_payment_sequential", BooleanType(), True),
    StructField("flag_missing_payment_type", BooleanType(), True),
    StructField("flag_missing_payment_installments", BooleanType(), True),
    StructField("flag_missing_payment_value", BooleanType(), True),

    StructField("flag_invalid_payment_sequential", BooleanType(), True),
    StructField("flag_invalid_payment_installments", BooleanType(), True),
    StructField("flag_invalid_payment_value", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


ORDER_REVIEWS_SCHEMA = StructType([
    StructField("review_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("review_score", IntegerType(), True),
    StructField("review_comment_title", StringType(), True),
    StructField("review_comment_message", StringType(), True),
    StructField("review_creation_date", TimestampType(), True),
    StructField("review_answer_timestamp", TimestampType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_review_id", BooleanType(), True),
    StructField("flag_missing_order_id", BooleanType(), True),
    StructField("flag_missing_review_score", BooleanType(), True),
    StructField("flag_missing_review_creation_date", BooleanType(), True),
    StructField("flag_missing_review_answer_timestamp", BooleanType(), True),

    StructField("flag_invalid_review_score", BooleanType(), True),
    StructField("flag_invalid_review_creation_date", BooleanType(), True),
    StructField("flag_invalid_review_answer_timestamp", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


SELLERS_SCHEMA = StructType([
    StructField("seller_id", StringType(), True),
    StructField("seller_zip_code_prefix", StringType(), True),
    StructField("seller_city", StringType(), True),
    StructField("seller_state", StringType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_seller_id", BooleanType(), True),
    StructField("flag_missing_seller_zip_code_prefix", BooleanType(), True),
    StructField("flag_missing_seller_city", BooleanType(), True),
    StructField("flag_missing_seller_state", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


GEOLOCATION_SCHEMA = StructType([
    StructField("geolocation_zip_code_prefix", StringType(), True),
    StructField("geolocation_lat", DoubleType(), True),
    StructField("geolocation_lng", DoubleType(), True),
    StructField("geolocation_city", StringType(), True),
    StructField("geolocation_state", StringType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_zip_code_prefix", BooleanType(), True),
    StructField("flag_missing_latitude", BooleanType(), True),
    StructField("flag_missing_longitude", BooleanType(), True),
    StructField("flag_missing_city", BooleanType(), True),
    StructField("flag_missing_state", BooleanType(), True),

    StructField("flag_invalid_latitude", BooleanType(), True),
    StructField("flag_invalid_longitude", BooleanType(), True),
])


PRODUCT_CATEGORY_TRANSLATION_SCHEMA = StructType([
    StructField("product_category_name", StringType(), True),
    StructField("product_category_name_english", StringType(), True),

    *METADATA_FIELDS,

    StructField("flag_missing_product_category_name", BooleanType(), True),
    StructField("flag_missing_product_category_name_english", BooleanType(), True),

    *PRIMARY_KEY_VALIDATION_FIELDS,
])


SILVER_SCHEMAS = {
    "orders": ORDERS_SCHEMA,
    "customers": CUSTOMERS_SCHEMA,
    "products": PRODUCTS_SCHEMA,
    "order_items": ORDER_ITEMS_SCHEMA,
    "order_payments": ORDER_PAYMENTS_SCHEMA,
    "order_reviews": ORDER_REVIEWS_SCHEMA,
    "sellers": SELLERS_SCHEMA,
    "geolocation": GEOLOCATION_SCHEMA,
    "product_category_name_translation": PRODUCT_CATEGORY_TRANSLATION_SCHEMA,
}