-- 결제 요청·수납·환불·취소 이벤트를 선택하고 payload를 결제 도메인 타입으로 변환한다.
-- 수납 이벤트 1건 = 거래 1건 = 결제수단 1개. 한 번에 낸 거래들은 payment_group_id로 묶인다.
WITH payment_input AS (
    SELECT *
    FROM silver_events_input
    WHERE event_type IN (
        'payment_requested',
        'payment_received',
        'payment_refunded',
        'payment_canceled'
    )
), parsed AS (
    SELECT *, from_json(payload, 'STRUCT<
        payment_id: STRING, payment_transaction_id: STRING,
        request_amount_krw: STRING, amount_krw: STRING,
        payout_amount_krw: STRING, refund_amount_krw: STRING,
        paid_amount_krw: STRING, unpaid_amount_krw: STRING,
        payment_status: STRING, needs_repayment: BOOLEAN,
        refund_type: STRING, booking_id: STRING, visit_id: STRING,
        visit_type: STRING, customer_id: STRING, method: STRING,
        payment_group_id: STRING, transaction_type: STRING,
        occurred_at: STRING
    >') AS payment
    FROM payment_input
), typed AS (
    SELECT
        event_id,
        event_type,
        schema_version,
        event_time,
        ingest_time,
        shop_id,
        aggregate_id,
        aggregate_type,
        try_cast(payment.payment_id AS BIGINT) AS payment_id,
        try_cast(payment.payment_transaction_id AS BIGINT) AS payment_transaction_id,
        payment.transaction_type AS transaction_type,
        try_cast(payment.request_amount_krw AS BIGINT) AS request_amount_krw,
        try_cast(payment.amount_krw AS BIGINT) AS amount_krw,
        try_cast(payment.payout_amount_krw AS BIGINT) AS payout_amount_krw,
        try_cast(payment.refund_amount_krw AS BIGINT) AS refund_amount_krw,
        try_cast(payment.paid_amount_krw AS BIGINT) AS paid_amount_krw,
        try_cast(payment.unpaid_amount_krw AS BIGINT) AS unpaid_amount_krw,
        try_cast(payment.occurred_at AS TIMESTAMP) AS occurred_at,
        try_cast(payment.booking_id AS BIGINT) AS booking_id,
        try_cast(payment.visit_id AS BIGINT) AS visit_id,
        try_cast(payment.customer_id AS BIGINT) AS customer_id,
        payment.payment_status AS payment_status,
        payment.needs_repayment AS needs_repayment,
        payment.refund_type AS refund_type,
        payment.visit_type AS visit_type,
        payment.method AS method,
        payment.payment_group_id AS payment_group_id,
        payload,
        kafka_key,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        kafka_timestamp,
        kafka_headers,
        bronze_ingested_at,
        (payment.payment_id IS NOT NULL
            AND try_cast(payment.payment_id AS BIGINT) IS NULL)
        OR (payment.payment_transaction_id IS NOT NULL
            AND try_cast(payment.payment_transaction_id AS BIGINT) IS NULL)
        OR (payment.request_amount_krw IS NOT NULL
            AND try_cast(payment.request_amount_krw AS BIGINT) IS NULL)
        OR (payment.amount_krw IS NOT NULL
            AND try_cast(payment.amount_krw AS BIGINT) IS NULL)
        OR (payment.payout_amount_krw IS NOT NULL
            AND try_cast(payment.payout_amount_krw AS BIGINT) IS NULL)
        OR (payment.refund_amount_krw IS NOT NULL
            AND try_cast(payment.refund_amount_krw AS BIGINT) IS NULL)
        OR (payment.paid_amount_krw IS NOT NULL
            AND try_cast(payment.paid_amount_krw AS BIGINT) IS NULL)
        OR (payment.unpaid_amount_krw IS NOT NULL
            AND try_cast(payment.unpaid_amount_krw AS BIGINT) IS NULL)
        OR (payment.occurred_at IS NOT NULL
            AND try_cast(payment.occurred_at AS TIMESTAMP) IS NULL)
        OR (payment.booking_id IS NOT NULL
            AND try_cast(payment.booking_id AS BIGINT) IS NULL)
        OR (payment.visit_id IS NOT NULL
            AND try_cast(payment.visit_id AS BIGINT) IS NULL)
        OR (payment.customer_id IS NOT NULL
            AND try_cast(payment.customer_id AS BIGINT) IS NULL)
        AS invalid_payment_type
    FROM parsed
), flagged AS (
    -- 거래 필드를 이벤트마다 반복해서 쓰지 않도록 두 가지 플래그로 한 번만 계산한다.
    SELECT *,
        -- 돈이 움직이지 않은 이벤트(요청·취소)는 거래 필드가 하나도 없어야 한다.
        (payment_transaction_id IS NULL AND transaction_type IS NULL
            AND amount_krw IS NULL AND refund_type IS NULL
            AND method IS NULL AND payment_group_id IS NULL) AS has_no_transaction,
        -- 돈이 움직인 이벤트(수납·환불)는 거래 1건 = 결제수단 1개가 온전히 있어야 한다.
        -- method가 NULL이면 IN 결과도 NULL이라 COALESCE로 거짓으로 만든다.
        (payment_transaction_id > 0
            AND amount_krw > 0 AND amount_krw <= request_amount_krw
            AND COALESCE(method IN ('card', 'cash', 'bank_transfer', 'easy_pay'), FALSE)
            AND payment_group_id IS NOT NULL) AS has_valid_transaction
    FROM typed
), validated AS (
    SELECT *, CASE
        -- 1. 형식: 값은 있는데 숫자·시각으로 바뀌지 않는 필드가 있다.
        WHEN invalid_payment_type THEN 'invalid_payment_type'
        -- 2. 주인: 공통 관문이 읽은 aggregate가 이 결제(payment_id)를 가리키는가.
        WHEN aggregate_type <> 'payment' OR payment_id IS NULL OR aggregate_id <> payment_id
            THEN 'aggregate_mismatch'
        -- 3. 필수 ID: 결제는 항상 방문과 고객에 속한다(booking_id는 워크인이면 없다).
        WHEN payment_id <= 0 THEN 'invalid_payment_id'
        WHEN visit_id IS NULL OR visit_id <= 0 THEN 'invalid_visit_id'
        WHEN customer_id IS NULL OR customer_id <= 0 THEN 'invalid_customer_id'
        -- 4. 요약 금액: 모든 결제 이벤트는 청구액과 결과 요약을 싣고, 서로 계산이 맞아야 한다.
        WHEN request_amount_krw IS NULL OR request_amount_krw <= 0
            THEN 'invalid_payment_request_amount'
        WHEN payout_amount_krw IS NULL OR payout_amount_krw < 0
            OR refund_amount_krw IS NULL OR refund_amount_krw < 0
            OR paid_amount_krw IS NULL OR paid_amount_krw < 0
            OR unpaid_amount_krw IS NULL OR unpaid_amount_krw < 0
            OR needs_repayment IS NULL
            THEN 'invalid_payment_summary'
        -- 받은 총액 = 현재 남은 결제액 + 환불액, 청구액을 넘게 받을 수 없다.
        WHEN payout_amount_krw <> paid_amount_krw + refund_amount_krw
            OR paid_amount_krw > request_amount_krw
            THEN 'inconsistent_payment_amounts'
        -- 5. 상태: 생산자가 계산한 상태가 금액과 맞는가. 다시 계산하지 않고 일관성만 본다.
        -- MySQL chk_payments_status_matches_amounts(0004)와 같은 정상 조합 목록이다.
        -- needs_repayment는 unpaid 조합에서만 참일 수 있으므로 따로 검사하지 않는다.
        WHEN NOT COALESCE(
            (payment_status = 'unpaid'
                AND paid_amount_krw < request_amount_krw
                AND unpaid_amount_krw = request_amount_krw - paid_amount_krw)
            OR (payment_status = 'paid'
                AND paid_amount_krw = request_amount_krw
                AND unpaid_amount_krw = 0 AND NOT needs_repayment)
            OR (payment_status = 'partially_refunded'
                AND paid_amount_krw > 0 AND paid_amount_krw < request_amount_krw
                AND refund_amount_krw > 0
                AND unpaid_amount_krw = 0 AND NOT needs_repayment)
            OR (payment_status = 'refunded'
                AND paid_amount_krw = 0 AND refund_amount_krw > 0
                AND unpaid_amount_krw = 0 AND NOT needs_repayment)
            -- 취소는 거래가 한 번도 없던 청구만 가능하다.
            OR (payment_status = 'canceled'
                AND payout_amount_krw = 0 AND refund_amount_krw = 0
                AND paid_amount_krw = 0 AND unpaid_amount_krw = 0
                AND NOT needs_repayment),
            FALSE
        ) THEN 'inconsistent_payment_status'
        -- 6. 이벤트 종류: 상태 검사는 이벤트 종류를 보지 않으므로 종류별로 결과와 거래를 맞춘다.
        -- 요청은 청구서 생성이라 돈이 움직이지 않고, 결과는 전액 미수다.
        WHEN event_type = 'payment_requested' AND NOT (
            has_no_transaction AND payment_status = 'unpaid'
            AND payout_amount_krw = 0 AND NOT needs_repayment
        ) THEN 'invalid_payment_requested_fields'
        -- 수납은 돈이 들어온 거래 1건이다. refund_type은 환불 전용이다.
        WHEN event_type = 'payment_received' AND NOT (
            has_valid_transaction AND refund_type IS NULL
        ) THEN 'invalid_payment_received_fields'
        -- 환불도 거래 1건이다. 남은 결제액이 0이면 전액(full), 남아 있으면 부분(partial).
        WHEN event_type = 'payment_refunded' AND NOT (
            has_valid_transaction
            AND COALESCE(refund_type = CASE WHEN paid_amount_krw = 0 THEN 'full' ELSE 'partial' END, FALSE)
        ) THEN 'invalid_payment_refunded_fields'
        -- 취소는 돈이 움직이지 않으며, 결과 상태는 반드시 canceled다.
        WHEN event_type = 'payment_canceled' AND NOT (
            has_no_transaction AND payment_status = 'canceled'
        ) THEN 'invalid_payment_canceled_fields'
        ELSE NULL
    END AS validation_error
    FROM flagged
)
SELECT * FROM validated
