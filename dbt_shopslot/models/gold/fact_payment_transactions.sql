{{
  config(
    materialized='table',
    tblproperties={
      'format-version': '2',
      'write.format.default': 'parquet'
    }
  )
}}
-- 한 행 = 돈이 오간 거래 1건(수납 또는 환불). 매출 통계의 원재료다.
-- 필터가 될 값은 ID와 코드로 남기고, 이름 같은 속성은 차원 테이블에서 붙인다.
-- 날짜는 거래 날짜(수납일) 기준이다. spark.sql.session.timeZone=Asia/Seoul이라 한국 날짜로 잘린다.
select
    payment_transaction_id,
    payment_id,
    payment_group_id,
    shop_id,
    customer_id,
    visit_id,
    booking_id,
    visit_type,
    method,
    transaction_type,
    refund_type,
    occurred_at,
    cast(occurred_at as date) as transaction_date,
    amount_krw,
    -- 환불은 매출에서 빠지는 돈이라 부호를 반대로 둔다. 합계만 내면 순매출이 된다.
    case when transaction_type = 'refund' then -amount_krw else amount_krw end as signed_amount_krw,
    event_id
from {{ source('existing_silver', 'payment_events_clean') }}
where event_type in ('payment_received', 'payment_refunded')
