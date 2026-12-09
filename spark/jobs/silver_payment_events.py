"""Build typed payment lifecycle events from the common events_clean boundary."""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from event_dq import write_event_dq

SOURCE = "lakehouse.silver.events_clean"
TARGET = "lakehouse.silver.payment_events_clean"
SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "silver"
# 한 결제(payment_id)의 모든 이벤트에서 같아야 하는 컬럼.
PAYMENT_FIXED_COLUMNS: list[str] = [
    "request_amount_krw",
    "visit_id",
    "customer_id",
    "booking_id",
    "shop_id",
]


def stop_if_any(violations: DataFrame, message: str) -> None:
    """Stop the run when a cross-row rule is broken; print a few examples first."""
    sample = violations.limit(5).collect()
    if sample:
        for row in sample:
            print(f"cross-row violation: {row.asDict()}", flush=True)
        raise RuntimeError(f"{message}; payment_events_clean was not replaced.")


def candidates(spark: SparkSession, source: DataFrame) -> DataFrame:
    source.createOrReplaceTempView("silver_events_input")
    return spark.sql((SQL_DIR / "parse_payment_events.sql").read_text())


def clean_events(spark: SparkSession, parsed: DataFrame) -> DataFrame:
    parsed.createOrReplaceTempView("silver_payment_event_candidates")
    return spark.sql((SQL_DIR / "payment_events_clean.sql").read_text())


def main() -> None:
    spark = SparkSession.builder.appName("shopslot-silver-payment-events").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        # Keep one consistent events_clean version for the whole full-refresh run.
        snapshot = spark.sql(
            f"SELECT snapshot_id FROM {SOURCE}.refs WHERE name = 'main'"
        ).first()
        if snapshot is None:
            raise RuntimeError(
                "events_clean has no committed snapshot; run make silver-events-clean first."
            )

        source = spark.read.option(
            "snapshot-id", str(snapshot.snapshot_id)
        ).table(SOURCE)
        source_count = source.count()
        if not source_count:
            raise RuntimeError(
                "events_clean is empty; refusing to replace payment_events_clean."
            )

        parsed = candidates(spark, source).cache()
        try:
            input_count = parsed.count()
            if not input_count:
                raise RuntimeError(
                    "events_clean has no payment events; existing table is preserved."
                )

            rejected = parsed.filter("validation_error IS NOT NULL")
            rejected_count = rejected.count()
            rejected.groupBy("validation_error").count().show(truncate=False)

            # 행 사이 검사: 한 행만 보는 parse SQL로는 알 수 없는 모순이다.
            # 각 이벤트는 정상인데 같이 놓으면 어긋나므로 어느 쪽이 맞는지 판단할 수 없다.
            # 그래서 행을 버리지 않고 job을 멈추며, 기존 Silver는 그대로 둔다.
            valid = parsed.filter("validation_error IS NULL")

            # 1. 거래 1건은 이벤트 1건이다. 같은 거래 ID가 두 번 나오면 돈이 두 번 집계된다.
            stop_if_any(
                valid.filter("payment_transaction_id IS NOT NULL")
                .groupBy("payment_transaction_id")
                .count()
                .filter("count > 1"),
                "Multiple valid events use the same payment_transaction_id",
            )

            # 2. 한 결제 안에서 바뀌면 안 되는 값: 청구액과 조상(방문, 고객, 예약, 매장).
            # countDistinct는 NULL을 세지 않으므로 워크인(booking_id NULL)과 예약 값이
            # 섞인 경우도 잡도록 NULL을 -1로 바꿔 센다.
            stop_if_any(
                valid.groupBy("payment_id")
                .agg(*[
                    F.countDistinct(F.coalesce(F.col(column), F.lit(-1))).alias(column)
                    for column in PAYMENT_FIXED_COLUMNS
                ])
                .filter(" OR ".join(f"{column} > 1" for column in PAYMENT_FIXED_COLUMNS)),
                "Events for one payment_id disagree on request amount or ancestors "
                f"({', '.join(PAYMENT_FIXED_COLUMNS)})",
            )

            # 3. 청구는 결제당 한 번만 생긴다. 요청이 아예 없는 결제(orphan)는
            # 완전성 문제라 여기서 보지 않고 이후 정합성 검사에서 다룬다.
            stop_if_any(
                valid.filter("event_type = 'payment_requested'")
                .groupBy("payment_id")
                .count()
                .filter("count > 1"),
                "A payment_id has more than one payment_requested event",
            )

            # 4. 1회 수납 묶음(payment_group_id)은 한 결제에만 속한다.
            stop_if_any(
                valid.filter("payment_group_id IS NOT NULL")
                .groupBy("payment_group_id")
                .agg(F.countDistinct("payment_id").alias("payments"))
                .filter("payments > 1"),
                "A payment_group_id is shared by more than one payment_id",
            )

            clean = clean_events(spark, parsed).cache()
            try:
                output_count = clean.count()
                if not output_count:
                    raise RuntimeError(
                        "No valid payment events; existing table is preserved."
                    )

                clean.createOrReplaceTempView("silver_payment_events_clean_result")
                spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
                spark.sql(f"""
                    CREATE OR REPLACE TABLE {TARGET} USING iceberg
                    TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')
                    AS SELECT * FROM silver_payment_events_clean_result
                """)
                write_event_dq(
                    spark,
                    rejected,
                    validation_stage="payment_events_clean",
                    source_snapshot_id=snapshot.snapshot_id,
                )

                print(
                    f"payment_events_clean written: snapshot={snapshot.snapshot_id}, "
                    f"events_clean={source_count}, payment_events={input_count}, "
                    f"rejected={rejected_count}, stored={output_count}",
                    flush=True,
                )
                clean.groupBy("event_type", "payment_status").count().orderBy(
                    "event_type", "payment_status"
                ).show(truncate=False)
            finally:
                clean.unpersist()
        finally:
            parsed.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
