
# transformations/gold_pipeline.py

from pyspark import pipelines as dp

from utilities.gold_config import GOLD_DIMENSIONS  # type: ignore
from utilities.gold_schemas import GOLD_SCHEMAS  # type: ignore

from utilities.gold_validation import (  # type: ignore
    GOLD_QUALITY_RULES,
    validate_gold_dataframe,
)

from transformations.gold_transformations import (  # type: ignore
    transform_gold_dataframe,
)


CATALOG = spark.conf.get("project.catalog")
SILVER_SCHEMA = spark.conf.get("project.silver_schema")
GOLD_SCHEMA = spark.conf.get("project.gold_schema")

SILVER_DATABASE = f"{CATALOG}.{SILVER_SCHEMA}"
GOLD_DATABASE = f"{CATALOG}.{GOLD_SCHEMA}"


def register_gold_dimension(
    table_name: str,
) -> None:
    """
    Register a Gold dimension using two pipeline datasets.

    1. Temporary validation view:
       - Loads Silver sources and Gold dependencies.
       - Applies Gold transformations.
       - Adds validation flags.
       - Applies data quality expectations.

    2. Final Gold materialized view:
       - Reads the validated temporary view.
       - Selects only the configured Gold schema.
    """

    if table_name not in GOLD_DIMENSIONS:
        raise ValueError(
            f"Unknown Gold dimension: {table_name}"
        )

    table_config = GOLD_DIMENSIONS[table_name]

    target_table = table_config["target_table"]
    target_name = f"{GOLD_DATABASE}.{target_table}"

    validation_view_name = f"{table_name}_validation"

    gold_schema = GOLD_SCHEMAS[table_name]
    rules = GOLD_QUALITY_RULES[table_name]

    # temporary validation view
    @dp.temporary_view(
        name=validation_view_name,
        comment=f"Temporary validation view for {table_name}",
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
        for dependency_name, dependency_table in (
            table_config["gold_dependencies"].items()
        ):
            source_data[dependency_name] = dp.read(
                f"{GOLD_DATABASE}.{dependency_table}"
            )

        # Apply dimension transformations.
        transformed_df = transform_gold_dataframe(
            table_name,
            source_data,
        )

        # Add validation flag columns.
        validated_df = validate_gold_dataframe(
            table_name,
            transformed_df,
        )

        # Keep validation flags available for expectations.
        return validated_df

    # final gold materialized view
    @dp.materialized_view(
        name=target_name,
        comment=f"Gold dimension: {table_name}",
    )
    def gold_dimension():

        validated_df = dp.read(
            validation_view_name
        )

        # Remove temporary validation flags.
        return validated_df.select(
            *gold_schema.fieldNames()
        )


for table_name in GOLD_DIMENSIONS:
    register_gold_dimension(table_name)
