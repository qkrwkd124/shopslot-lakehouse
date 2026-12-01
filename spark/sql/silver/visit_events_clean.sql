-- 공통 이벤트 계약과 event_id 중복 제거는 events_clean에서 끝났다.
-- 방문 도메인 계약을 통과한 방문 이벤트만 보존한다. 지금은 한 행 = 방문 한 건이다.
SELECT
    event_id,
    event_type,
    schema_version,
    event_time,
    ingest_time,
    visit_id,
    booking_id,
    shop_id,
    customer_id,
    visit_type,
    checked_in_at,
    payload,
    kafka_key,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    kafka_timestamp,
    kafka_headers,
    bronze_ingested_at
FROM silver_visit_event_candidates
WHERE validation_error IS NULL
