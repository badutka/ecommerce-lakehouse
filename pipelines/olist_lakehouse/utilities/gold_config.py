# utilities/gold_config.py


# ============================================================
# GOLD DIMENSIONS
# ============================================================

GOLD_DIMENSIONS = {
    "dim_geography": {
        "source_tables": {
            "customers": "customers",
            "sellers": "sellers",
        },
        "gold_dependencies": {},
        "target_table": "dim_geography",
    },

    "dim_customers": {
        "source_tables": {
            "customers": "customers",
        },
        "gold_dependencies": {},
        "target_table": "dim_customers",
    },

    "dim_products": {
        "source_tables": {
            "products": "products",
            "category_translation": "product_category_name_translation",
        },
        "gold_dependencies": {},
        "target_table": "dim_products",
    },

    "dim_sellers": {
        "source_tables": {
            "sellers": "sellers",
        },
        "gold_dependencies": {
            "geography": "dim_geography",
        },
        "target_table": "dim_sellers",
    },

    "dim_date": {
        "source_tables": {
            "orders": "orders",
        },
        "gold_dependencies": {},
        "target_table": "dim_date",
    },
}


# ============================================================
# GOLD FACTS
# ============================================================

GOLD_FACTS = {
    "fact_orders": {
        "source_tables": {
            "orders": "orders",
            "customers": "customers",
        },
        "gold_dependencies": {
            "dim_customers": "dim_customers",
            "dim_geography": "dim_geography",
            "dim_date": "dim_date",
        },
        "target_table": "fact_orders",
    },

    "fact_order_items": {
        "source_tables": {
            "order_items": "order_items",
        },
        "gold_dependencies": {
            "dim_products": "dim_products",
            "dim_sellers": "dim_sellers",
        },
        "target_table": "fact_order_items",
    },

    "fact_payments": {
        "source_tables": {
            "order_payments": "order_payments",
        },
        "gold_dependencies": {
            "fact_orders": "fact_orders",
        },
        "target_table": "fact_payments",
    },
}