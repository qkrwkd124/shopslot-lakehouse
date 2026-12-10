-- 결제 1건 = 1행. payment_events_clean에 기록된 이벤트 직후 요약 중 최신 상태를 선택한다.
WITH payment_events AS (
    SELECT *
    FROM silver_payment_events_clean
),
-- event_time이 같으면(분할 결제 등 같은 트랜잭션) kafka_offset으로 실제 기록 순서를 가른다.
-- 파티션 키가 shop_id라 한 결제의 이벤트는 같은 파티션에 있어 offset 비교가 유효하다.
latest_state AS (
    SELECT *, row_number() OVER (
        PARTITION BY payment_id
        ORDER BY event_time DESC, kafka_offset DESC
    ) AS state_rank
    FROM payment_events
),
-- 최초 결제 요청 시각을 보존하고 요청 이벤트가 누락된 결제를 식별한다.
creation AS (
    SELECT *, row_number() OVER (
        PARTITION BY payment_id
        ORDER BY event_time, kafka_offset
    ) AS creation_rank
    FROM payment_events
    WHERE event_type = 'payment_requested'
)
SELECT
    s.payment_id,
    -- 조상 ID는 결제의 모든 이벤트에서 같다(payment_events job의 행 사이 검사).
    s.visit_id,
    s.booking_id,
    s.shop_id,
    s.customer_id,
    s.visit_type,
    s.request_amount_krw,
    s.payout_amount_krw,
    s.refund_amount_krw,
    s.paid_amount_krw,
    s.unpaid_amount_krw,
    s.payment_status,
    s.needs_repayment,
    s.payment_transaction_id AS latest_transaction_id,
    s.transaction_type AS latest_transaction_type,
    s.amount_krw AS latest_transaction_amount_krw,
    s.method AS latest_transaction_method,
    c.payment_id IS NULL AS is_orphan,
    s.event_id AS state_event_id,
    s.event_type AS state_event_type,
    s.event_time AS state_event_time,
    c.event_time AS requested_event_time
FROM latest_state s
LEFT JOIN creation c
    ON c.payment_id = s.payment_id AND c.creation_rank = 1
WHERE s.state_rank = 1
