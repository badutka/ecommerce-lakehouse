# transformations/silver_pipeline.py

from pyspark import pipelines as dp

from utilities.silver_config import SILVER_TABLES
from utilities.silver_schemas import SILVER_SCHEMAS
from utilities.silver_validations import (
    SILVER_QUALITY_RULES,
    validate_silver_dataframe,
)
from transformations.silver_transformations import (
    transform_silver_dataframe,
)


# ============================================================
# ENVIRONMENT CONFIGURATION
# ============================================================

CATALOG = spark.conf.get("project.catalog")
BRONZE_SCHEMA = spark.conf.get("project.bronze_schema")
SILVER_SCHEMA = spark.conf.get("project.silver_schema")


BRONZE_DATABASE = f"{CATALOG}.{BRONZE_SCHEMA}"
SILVER_DATABASE = f"{CATALOG}.{SILVER_SCHEMA}"


# ============================================================
# SILVER DATASET REGISTRATION
# ============================================================

def register_silver_table(table_name: str) -> None:
    """
    Register a Silver materialized view for a Bronze source table.

    Processing:
        1. Read Bronze table.
        2. Apply Silver transformations.
        3. Add primary-key validation flags.
        4. Apply data quality expectations.
        5. Return the final Silver schema.
    """

    table_config = SILVER_TABLES[table_name]

    source_table = table_config["source_table"]
    target_table = table_config["target_table"]

    source_name = f"{BRONZE_DATABASE}.{source_table}"
    target_name = f"{SILVER_DATABASE}.{target_table}"

    silver_schema = SILVER_SCHEMAS[table_name]
    rules = SILVER_QUALITY_RULES[table_name]

    @dp.materialized_view(
        name=target_name,
        comment=f"Silver layer table for Olist {table_name}",
    )
    @dp.expect_all(rules.get("warn_rules", {}))
    @dp.expect_all_or_drop(rules.get("drop_rules", {}))
    @dp.expect_all_or_fail(rules.get("fail_rules", {}))
    def silver_table():

        # Read the corresponding Bronze table.
        bronze_df = spark.read.table(source_name)

        # Apply cleaning, standardization, casting
        # and table-specific transformations.
        transformed_df = transform_silver_dataframe(
            table_name,
            bronze_df,
        )

        # Add primary-key validation flags.
        validated_df = validate_silver_dataframe(
            table_name,
            transformed_df,
        )

        # Enforce the final Silver schema and column order.
        return validated_df.select(
            *silver_schema.fieldNames()
        )


# ============================================================
# REGISTER ALL SILVER TABLES
# ============================================================

for table_name in SILVER_TABLES:
    register_silver_table(table_name)
