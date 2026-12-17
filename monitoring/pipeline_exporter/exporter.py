"""ShopSlot 파이프라인 exporter: 기성 exporter로는 안 보이는 데이터 흐름 숫자를 내놓는다.

SCRAPE_SECONDS마다 다음을 읽는다.
- MySQL outbox_events: 원천이 쓴 이벤트 수와 마지막 행의 저장 시각
- Bronze 스트리밍 checkpoint: Bronze가 마지막으로 커밋한 Kafka offset

Spark Structured Streaming은 읽은 위치를 Kafka에 커밋하지 않고 자기 checkpoint 폴더에만 적는다.
그래서 Kafka 쪽 지표로는 Bronze lag을 알 수 없고, checkpoint 파일을 직접 읽어야 한다.
checkpoint 볼륨은 읽기 전용으로 마운트한다.

Prometheus에서 Redpanda 지표와 함께 계산한다.
  CDC 공백   = shopslot_outbox_rows - Kafka 생산 건수
  Bronze lag = Kafka 최신 offset - shopslot_bronze_committed_offset
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pymysql
from prometheus_client import Counter, Gauge, start_http_server

SCRAPE_SECONDS = int(os.environ.get("SCRAPE_SECONDS", "15"))
CHECKPOINT_DIR = Path(os.environ.get("BRONZE_CHECKPOINT_DIR", "/checkpoints/shopslot-events-v1"))

OUTBOX_ROWS = Gauge("shopslot_outbox_rows", "Rows in MySQL outbox_events (events written at the source)")
OUTBOX_LATEST = Gauge(
    "shopslot_outbox_latest_created_timestamp_seconds",
    "System time (unix seconds) when the newest outbox row was saved",
)
BRONZE_OFFSET = Gauge(
    "shopslot_bronze_committed_offset",
    "Next Kafka offset Bronze will read, from its latest committed streaming batch",
    ["topic", "partition"],
)
BRONZE_BATCH = Gauge("shopslot_bronze_committed_batch_id", "Latest committed Bronze streaming batch id")
BRONZE_BATCH_TIME = Gauge(
    "shopslot_bronze_batch_timestamp_seconds",
    "Start time (unix seconds) of the latest committed Bronze batch",
)
UP = Gauge("shopslot_exporter_source_up", "1 if the last read of this source succeeded", ["source"])
ERRORS = Counter("shopslot_exporter_errors_total", "Failed reads per source", ["source"])


def read_mysql() -> None:
    connection = pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "mysql"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_USER", "shopslot"),
        password=os.environ.get("MYSQL_PASSWORD", "shopslot"),
        database=os.environ.get("MYSQL_DATABASE", "shopslot"),
        connect_timeout=5,
    )
    try:
        with connection.cursor() as cursor:
            # COUNT(*)는 인덱스를 훑는다. 수백만 행까지는 15초마다 돌려도 괜찮지만, 데이터가 커지면 지켜본다.
            cursor.execute("SELECT COUNT(*), UNIX_TIMESTAMP(MAX(created_at)) FROM outbox_events")
            rows, latest = cursor.fetchone()
    finally:
        connection.close()
    OUTBOX_ROWS.set(rows)
    if latest is not None:
        OUTBOX_LATEST.set(float(latest))


def numbered(directory: Path) -> list[int]:
    """배치 파일 이름은 0, 1, 2 ...이다. .1.tmp 같은 임시 파일은 건너뛴다."""
    return sorted(int(p.name) for p in directory.iterdir() if p.name.isdigit())


def read_checkpoint() -> None:
    commits = numbered(CHECKPOINT_DIR / "commits")
    if not commits:
        return
    batch_id = commits[-1]
    # offsets/<id>: 1줄 버전, 2줄 배치 메타데이터, 3줄부터 소스별 offset(JSON).
    lines = (CHECKPOINT_DIR / "offsets" / str(batch_id)).read_text().splitlines()
    metadata = json.loads(lines[1])
    for line in lines[2:]:
        for topic, partitions in json.loads(line).items():
            for partition, offset in partitions.items():
                BRONZE_OFFSET.labels(topic=topic, partition=partition).set(offset)
    BRONZE_BATCH.set(batch_id)
    BRONZE_BATCH_TIME.set(metadata.get("batchTimestampMs", 0) / 1000)


def collect(source: str, reader) -> None:
    try:
        reader()
        UP.labels(source=source).set(1)
    except Exception as error:  # 한 소스가 실패해도 다른 지표는 계속 내놓는다
        UP.labels(source=source).set(0)
        ERRORS.labels(source=source).inc()
        print(f"read failed source={source}: {error}", flush=True)


def main() -> None:
    port = int(os.environ.get("EXPORTER_PORT", "9108"))
    start_http_server(port)
    print(f"pipeline exporter on :{port}, every {SCRAPE_SECONDS}s, checkpoint={CHECKPOINT_DIR}", flush=True)
    while True:
        collect("mysql", read_mysql)
        collect("bronze_checkpoint", read_checkpoint)
        time.sleep(SCRAPE_SECONDS)


if __name__ == "__main__":
    main()
