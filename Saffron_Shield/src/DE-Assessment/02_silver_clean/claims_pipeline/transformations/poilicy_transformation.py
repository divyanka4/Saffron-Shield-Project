from pyspark import pipelines as dp
from pyspark.sql import functions as F


# 1. Incremental streaming source from Bronze
@dp.table(name="policy_changes_cdc_source")
def policy_changes_cdc_source():

    return (
        spark.readStream
        .table("claims.bronze.policy_changes_cdc")
        .select(
            "member_id",
            "policy_id",
            "plan_code",
            "effective_from",
            "op",
            "op_ts"
        )
    )


# 2. Create the SCD Type 2 target
dp.create_streaming_table(
    name="policy_scd2_history"
)


# 3. Apply CDC events using AUTO CDC
dp.create_auto_cdc_flow(
    target="policy_scd2_history",
    source="policy_changes_cdc_source",

    # Identify each member's policy timeline
    keys=["member_id"],

    # Actual CDC event chronology
    sequence_by=F.col("op_ts"),

    # DELETE closes the active policy version
    apply_as_deletes=F.expr("op = 'DELETE'"),

    # Exclude CDC control columns
    except_column_list=["op", "op_ts"],

    # Preserve historical versions
    stored_as_scd_type=2
)


# 4. Publish the required Silver table
@dp.table(name="dim_policy_scd2")
def dim_policy_scd2():

    return (
        spark.read.table("policy_scd2_history")
        .select(
            "member_id",
            "policy_id",
            "plan_code",
            "effective_from",
            F.col("__START_AT").alias("_START_AT"),
            F.col("__END_AT").alias("_END_AT")
        )
    )