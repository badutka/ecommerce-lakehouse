# utilities/gold_config.py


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