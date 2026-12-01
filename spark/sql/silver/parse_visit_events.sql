-- events_clean에서 방문 이벤트만 선택하고 방문 전용 payload를 타입화한다.
-- 지금 방문 이벤트는 visit_created 하나라서 결과의 한 행이 곧 방문 한 건이다.
WITH visit_input AS (
    SELECT *
    FROM silver_events_input
    WHERE event_type IN ('visit_created')
), parsed AS (
    SELECT *, from_json(payload, 'STRUCT<
        visit_id: STRING, booking_id: STRING, customer_id: STRING,
        visit_type: STRING, checked_in_at: STRING
    >') AS visit
    FROM visit_input
), typed AS (
    SELECT
        event_id,
        event_type,
        schema_version,
        event_time,
        ingest_time,
        aggregate_type,
        aggregate_id,
        shop_id,
        try_cast(visit.visit_id AS BIGINT) AS visit_id,
        try_cast(visit.booking_id AS BIGINT) AS booking_id,
        try_cast(visit.customer_id AS BIGINT) AS customer_id,
        visit.visit_type AS visit_type,
        try_cast(visit.checked_in_at AS TIMESTAMP) AS checked_in_at,
        payload,
        kafka_key,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        kafka_timestamp,
        kafka_headers,
        bronze_ingested_at,
        -- 값은 있는데 형식이 틀린 경우. 워크인의 booking_id처럼 아예 없는 값은 여기서 잡지 않는다.
        (visit.visit_id IS NOT NULL AND try_cast(visit.visit_id AS BIGINT) IS NULL)
        OR (visit.booking_id IS NOT NULL AND try_cast(visit.booking_id AS BIGINT) IS NULL)
        OR (visit.customer_id IS NOT NULL AND try_cast(visit.customer_id AS BIGINT) IS NULL)
        OR (visit.checked_in_at IS NOT NULL AND try_cast(visit.checked_in_at AS TIMESTAMP) IS NULL)
        AS invalid_visit_type
    FROM parsed
)
SELECT *, CASE
    WHEN invalid_visit_type THEN 'invalid_visit_type'
    -- 주인 일치: 공통 관문이 읽은 aggregate와 payload의 visit_id가 같은 방문을 가리키는가.
    WHEN aggregate_type <> 'visit' OR visit_id IS NULL OR aggregate_id <> visit_id
        THEN 'aggregate_mismatch'
    WHEN customer_id IS NULL OR customer_id <= 0
        OR checked_in_at IS NULL
        OR visit_type IS NULL OR visit_type NOT IN ('booked', 'walk_in', 'no_reception')
        THEN 'invalid_visit_created_fields'
    -- 원천 visits 테이블의 CHECK와 같은 규칙: 예약 방문만 booking_id를 가진다.
    WHEN (visit_type = 'booked') <> (booking_id IS NOT NULL)
        THEN 'invalid_visit_booking_link'
    WHEN booking_id IS NOT NULL AND booking_id <= 0
        THEN 'invalid_visit_booking_link'
    ELSE NULL
END AS validation_error
FROM typed
