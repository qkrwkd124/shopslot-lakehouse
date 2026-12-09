"""Build typed visit events from the common events_clean boundary.

Only visit_created exists today, so one row = one visit and no separate current table is needed."""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from event_dq import write_event_dq

SOURCE = "lakehouse.silver.events_clean"
TARGET = "lakehouse.silver.visit_events_clean"
SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "silver"


def candidates(spark: SparkSession, source: DataFrame) -> DataFrame:
    source.createOrReplaceTempView("silver_events_input")
    return spark.sql((SQL_DIR / "parse_visit_events.sql").read_text())


def clean_events(spark: SparkSession, parsed: DataFrame) -> DataFrame:
    parsed.createOrReplaceTempView("silver_visit_event_candidates")
    return spark.sql((SQL_DIR / "visit_events_clean.sql").read_text())


def main() -> None:
    spark = SparkSession.builder.appName("shopslot-silver-visit-events").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        # Freeze the validated common-event boundary for this run.
        snapshot = spark.sql(f"SELECT snapshot_id FROM {SOURCE}.refs WHERE name = 'main'").first()
        if snapshot is None:
            raise RuntimeError("events_clean has no committed snapshot; run make silver-events-clean first.")
        source = spark.read.option("snapshot-id", str(snapshot.snapshot_id)).table(SOURCE)
        source_count = source.count()
        if not source_count:
            raise RuntimeError("events_clean is empty; refusing to replace visit_events_clean.")

        parsed = candidates(spark, source).cache()
        try:
            input_count = parsed.count()
            if not input_count:
                raise RuntimeError("events_clean has no visit events; existing table is preserved.")
            rejected = parsed.filter("validation_error IS NOT NULL")
            rejected_count = rejected.count()
            rejected.groupBy("validation_error").count().show(truncate=False)
            clean = clean_events(spark, parsed).cache()
            try:
                output_count = clean.count()
                if not output_count:
                    raise RuntimeError("No valid events; existing Silver is preserved.")
                # Grain is one row per visit. event_id dedup cannot catch two different
                # events for the same visit, and we cannot tell which one is right.
                duplicates = clean.groupBy("visit_id").count().filter("count > 1")
                if duplicates.limit(1).count():
                    raise RuntimeError(
                        "visit_events_clean has more than one row for a visit_id; "
                        "existing Silver is preserved."
                    )
                clean.createOrReplaceTempView("silver_clean_result")
                spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
                # SparkCatalog supports atomic RTAS: readers see old or new table state.
                # Full refresh of this derived table only; upstream tables are never modified.
                spark.sql(f"""
                    CREATE OR REPLACE TABLE {TARGET} USING iceberg
                    TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')
                    AS SELECT * FROM silver_clean_result
                """)
                write_event_dq(
                    spark,
                    rejected,
                    validation_stage="visit_events_clean",
                    source_snapshot_id=snapshot.snapshot_id,
                )
                print(f"visit_events_clean written: snapshot={snapshot.snapshot_id}, "
                      f"events_clean={source_count}, visit_events={input_count}, "
                      f"rejected={rejected_count}, stored={output_count}", flush=True)
                clean.groupBy("event_type").count().orderBy("event_type").show(truncate=False)
            finally:
                clean.unpersist()
        finally:
            parsed.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
