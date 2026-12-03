# utilities/silver_config.py

# ---------------------------------------------------------
# Shared metadata
# ---------------------------------------------------------

METADATA_COLUMNS = [
    "ingestion_timestamp",
    "source_file",
]

# ---------------------------------------------------------
# Silver table registry
# ---------------------------------------------------------

SILVER_TABLES = {
    "orders": {
        "source_table": "orders",
        "target_table": "orders",
        "key_columns": ["order_id"],
        "timestamp_columns": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
        "timestamp_format": "yyyy-MM-dd HH:mm:ss",
    },
    "customers": {
        "source_table": "customers",
        "target_table": "customers",
        "key_columns": ["customer_id"],
        "uppercase_columns": ["customer_state"],
    },
    "products": {
        "source_table": "products",
        "target_table": "products",
        "key_columns": ["product_id"],
        "integer_columns": [
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
        ],
        "double_columns": [
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
    },
    "order_items": {
        "source_table": "order_items",
        "target_table": "order_items",
        "key_columns": ["order_id", "order_item_id"],
        "integer_columns": ["order_item_id"],
        "decimal_columns": ["price", "freight_value"],
        "timestamp_columns": ["shipping_limit_date"],
        "timestamp_format": "yyyy-MM-dd HH:mm:ss",
    },
    "order_payments": {
        "source_table": "order_payments",
        "target_table": "order_payments",
        "key_columns": ["order_id", "payment_sequential"],
        "integer_columns": [
            "payment_sequential",
            "payment_installments",
        ],
        "decimal_columns": ["payment_value"],
    },
    "order_reviews": {
        "source_table": "order_reviews",
        "target_table": "order_reviews",
        "key_columns": ["order_id", "review_id"],
        "integer_columns": ["review_score"],
        "timestamp_columns": [
            "review_creation_date",
            "review_answer_timestamp",
        ],
        "timestamp_format": "yyyy-MM-dd HH:mm:ss",
    },
    "sellers": {
        "source_table": "sellers",
        "target_table": "sellers",
        "key_columns": ["seller_id"],
        "uppercase_columns": ["seller_state"],
    },
    "geolocation": {
        "source_table": "geolocation",
        "target_table": "geolocation",
        "deduplication_columns": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
        "double_columns": [
            "geolocation_lat",
            "geolocation_lng",
        ],
        "uppercase_columns": ["geolocation_state"],
    },
    "product_category_name_translation": {
        "source_table": "product_category_name_translation",
        "target_table": "product_category_name_translation",
        "key_columns": ["product_category_name"],
        "lowercase_columns": [
            "product_category_name",
            "product_category_name_english",
        ],
    },
}
