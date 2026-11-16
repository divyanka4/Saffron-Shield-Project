
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# =====================================================
# 1. DEDUPLICATION
# =====================================================

@dp.table(name="claims_deduplicated")
def claims_deduplicated():

    df = spark.read.table("claims.bronze.claims")

    w = Window.partitionBy("claim_id").orderBy(
        F.to_timestamp("submitted_ts").desc(),
        F.col("_ingest_ts").desc()
    )

    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )


# =====================================================
# 2. VALIDATION: Q-A TO Q-E
# =====================================================

@dp.expect("passes_q_a", "passes_q_a = true")
@dp.expect("passes_q_b", "passes_q_b = true")
@dp.expect("passes_q_c", "passes_q_c = true")
@dp.expect("passes_q_d", "passes_q_d = true")
@dp.expect("passes_q_e", "passes_q_e = true")
@dp.table(name="claims_validated")
def claims_validated():

    df = dp.read("claims_deduplicated")

    # Reference existence markers
    members = (
        spark.read.table("claims.raw.members")
        .select("member_id")
        .distinct()
        .withColumn("_member_found", F.lit(True))
    )

    hospitals = (
        spark.read.table("claims.raw.hospitals")
        .select("hospital_id")
        .distinct()
        .withColumn("_hospital_found", F.lit(True))
    )

    # Left joins preserve invalid claims
    df = (
        df.join(members, on="member_id", how="left")
          .join(hospitals, on="hospital_id", how="left")
    )

    # All five validation flags
    df = df.withColumns({

        # Q-A: Referential integrity
        "passes_q_a": F.coalesce(
            F.col("_member_found").isNotNull()
            & F.col("_hospital_found").isNotNull(),
            F.lit(False)
        ),

        # Q-B: Date ordering
        "passes_q_b": F.coalesce(
            F.col("admission_date").isNotNull()
            & F.col("discharge_date").isNotNull()
            & (
                F.to_date("admission_date")
                <= F.to_date("discharge_date")
            )
            & (
                F.to_date("submitted_ts")
                >= F.to_date("admission_date")
            )
            & (
                (F.col("status") != "settled")
                | (
                    F.col("submitted_ts").isNotNull()
                    & F.col("settled_ts").isNotNull()
                    & (
                        F.to_timestamp("settled_ts")
                        > F.to_timestamp("submitted_ts")
                    )
                )
            ),
            F.lit(False)
        ),

        # Q-C: Amount sanity
        "passes_q_c": F.coalesce(
            F.col("billed_amount").isNotNull()
            & (F.col("billed_amount") > 0)
            & (
                F.col("approved_amount").isNull()
                | (F.col("approved_amount") >= 0)
            )
            & (
                F.col("approved_amount").isNull()
                | (
                    F.col("approved_amount")
                    <= F.col("billed_amount")
                )
            ),
            F.lit(False)
        ),

        # Q-D: Status consistency
        "passes_q_d": F.coalesce(
            F.col("status").isin(
                "submitted", "approved", "rejected", "settled"
            )
            & (
                (F.col("status") != "submitted")
                | (
                    F.col("approved_amount").isNull()
                    & F.col("rejection_code").isNull()
                    & F.col("settled_ts").isNull()
                )
            )
            & (
                (F.col("status") != "approved")
                | (
                    F.col("approved_amount").isNotNull()
                    & F.col("rejection_code").isNull()
                    & F.col("settled_ts").isNull()
                )
            )
            & (
                (F.col("status") != "rejected")
                | (
                    F.col("rejection_code").isNotNull()
                    & F.col("settled_ts").isNull()
                )
            )
            & (
                (F.col("status") != "settled")
                | (
                    F.col("approved_amount").isNotNull()
                    & F.col("settled_ts").isNotNull()
                    & F.col("rejection_code").isNull()
                )
            ),
            F.lit(False)
        ),

        # Q-E: Room days calculation
        "passes_q_e": F.coalesce(
            F.col("room_days").isNotNull()
            & F.col("admission_date").isNotNull()
            & F.col("discharge_date").isNotNull()
            & (F.col("room_days") > 0)
            & (
                F.greatest(
                    F.datediff(
                        F.to_date("discharge_date"),
                        F.to_date("admission_date")
                    ),
                    F.lit(1)
                ) == F.col("room_days")
            ),
            F.lit(False)
        )
    })

    # Remove reference helper columns
    df = df.drop("_member_found", "_hospital_found")

    # Build failed_rules array
    rules = [
        ("Q-A", "passes_q_a"),
        ("Q-B", "passes_q_b"),
        ("Q-C", "passes_q_c"),
        ("Q-D", "passes_q_d"),
        ("Q-E", "passes_q_e")
    ]

    df = df.withColumn(
        "failed_rules",
        F.filter(
            F.array(*[
                F.when(~F.col(flag), F.lit(rule))
                for rule, flag in rules
            ]),
            lambda x: x.isNotNull()
        )
    )

    return df


# =====================================================
# 3. SILVER CLEAN CLAIMS
# =====================================================

@dp.table(name="claims_clean")
def claims_clean():

    df = dp.read("claims_validated")

    return (
        df.filter(F.size("failed_rules") == 0)

          # Convert STRING columns to proper DATE/TIMESTAMP types
          .withColumn(
              "admission_date",
              F.to_date("admission_date")
          )
          .withColumn(
              "discharge_date",
              F.to_date("discharge_date")
          )
          .withColumn(
              "submitted_ts",
              F.to_timestamp("submitted_ts")
          )
          .withColumn(
              "settled_ts",
              F.to_timestamp("settled_ts")
          )

          # Remove validation helper columns
          .drop(
              "passes_q_a",
              "passes_q_b",
              "passes_q_c",
              "passes_q_d",
              "passes_q_e",
              "failed_rules"
          )
    )


# =====================================================
# 4. SILVER QUARANTINE CLAIMS
# =====================================================

@dp.table(name="claims_quarantine")
def claims_quarantine():

    df = dp.read("claims_validated")

    return (
        df.filter(F.size("failed_rules") > 0)
    )
