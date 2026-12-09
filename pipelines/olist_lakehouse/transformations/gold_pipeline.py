# transformations/gold_pipeline.py

from pyspark import pipelines as dp

from utilities.gold_config import (
    GOLD_DIMENSIONS,
    GOLD_FACTS,
)

from utilities.gold_schemas import GOLD_SCHEMAS

from utilities.gold_validation import (
    GOLD_QUALITY_RULES,
    validate_gold_dataframe,
)

from transformations.gold_transformations import (
    transform_gold_dataframe,
)


# ============================================================
# ENVIRONMENT CONFIGURATION
# ============================================================

CATALOG = spark.conf.get("project.catalog")
SILVER_SCHEMA = spark.conf.get("project.silver_schema")
GOLD_SCHEMA = spark.conf.get("project.gold_schema")

SILVER_DATABASE = f"{CATALOG}.{SILVER_SCHEMA}"
GOLD_DATABASE = f"{CATALOG}.{GOLD_SCHEMA}"


# ============================================================
# SHARED GOLD DATASET REGISTRATION
# ============================================================

def _register_gold_dataset(
    table_name: str,
    table_config: dict,
    dataset_type: str,
) -> None:
    """
    Register a Gold dataset using two pipeline datasets.

    1. Temporary validation view:
       - Loads Silver sources and Gold dependencies.
       - Applies the Gold transformation.
       - Adds validation flags.
       - Applies data quality expectations.

    2. Final Gold materialized view:
       - Reads the temporary validation view.
       - Selects only the configured Gold schema.
    """

    target_table = table_config["target_table"]
    target_name = f"{GOLD_DATABASE}.{target_table}"

    validation_view_name = f"{table_name}_validation"

    gold_schema = GOLD_SCHEMAS[table_name]
    rules = GOLD_QUALITY_RULES[table_name]

    # --------------------------------------------------------
    # Temporary validation view
    # --------------------------------------------------------

    @dp.temporary_view(
        name=validation_view_name,
        comment=(
            f"Temporary validation view for Gold "
            f"{dataset_type}: {table_name}"
        ),
    )
    @dp.expect_all(
        rules.get("warn_rules", {})
    )
    @dp.expect_all_or_drop(
        rules.get("drop_rules", {})
    )
    @dp.expect_all_or_fail(
        rules.get("fail_rules", {})
    )
    def gold_validation_view():

        # Load Silver source tables.
        source_data = {
            source_name: spark.read.table(
                f"{SILVER_DATABASE}.{source_table}"
            )
            for source_name, source_table
            in table_config["source_tables"].items()
        }

        # Load dependencies from other Gold datasets.
        # dp.read establishes pipeline dependencies.
        for dependency_name, dependency_table in (
            table_config["gold_dependencies"].items()
        ):
            source_data[dependency_name] = dp.read(
                f"{GOLD_DATABASE}.{dependency_table}"
            )

        # Apply the appropriate Gold transformation.
        transformed_df = transform_gold_dataframe(
            table_name,
            source_data,
        )

        # Add validation flags.
        validated_df = validate_gold_dataframe(
            table_name,
            transformed_df,
            source_data,
        )

        # Keep flags available for expectations.
        return validated_df

    # --------------------------------------------------------
    # Final Gold materialized view
    # --------------------------------------------------------

    @dp.materialized_view(
        name=target_name,
        comment=f"Gold {dataset_type}: {table_name}",
    )
    def gold_materialized_view():

        validated_df = dp.read(
            validation_view_name
        )

        # Remove temporary validation flags and enforce
        # the configured output column order.
        return validated_df.select(
            *gold_schema.fieldNames()
        )


# ============================================================
# DIMENSION REGISTRATION
# ============================================================

def register_gold_dimension(
    table_name: str,
) -> None:
    """Register one Gold dimension."""

    if table_name not in GOLD_DIMENSIONS:
        raise ValueError(
            f"Unknown Gold dimension: {table_name}"
        )

    _register_gold_dataset(
        table_name=table_name,
        table_config=GOLD_DIMENSIONS[table_name],
        dataset_type="dimension",
    )


# ============================================================
# FACT REGISTRATION
# ============================================================

def register_gold_fact(
    table_name: str,
) -> None:
    """Register one Gold fact."""

    if table_name not in GOLD_FACTS:
        raise ValueError(
            f"Unknown Gold fact: {table_name}"
        )

    _register_gold_dataset(
        table_name=table_name,
        table_config=GOLD_FACTS[table_name],
        dataset_type="fact",
    )


# ============================================================
# REGISTER ALL GOLD DATASETS
# ============================================================

for table_name in GOLD_DIMENSIONS:
    register_gold_dimension(table_name)


for table_name in GOLD_FACTS:
    register_gold_fact(table_name)