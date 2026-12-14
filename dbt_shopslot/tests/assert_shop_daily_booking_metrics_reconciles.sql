-- 대사(reconciliation): 어제까지의 예약 생성·취소 이벤트 수가 일일 집계 합계와 같아야 한다.
-- 매장 개점일보다 이른 날짜의 이벤트는 날짜 뼈대에 없어 조용히 빠질 수 있다. 그 경우 여기서 걸린다.
with source_total as (
    select
        count(case when event_type = 'booking_created' then 1 end) as created,
        count(case when event_type = 'booking_cancelled' then 1 end) as cancelled
    from {{ source('existing_silver', 'booking_events_clean') }}
    where cast(event_time as date) < current_date()
),
gold_total as (
    select
        coalesce(sum(created_count), 0) as created,
        coalesce(sum(cancelled_count), 0) as cancelled
    from {{ ref('shop_daily_booking_metrics') }}
)
select s.created as source_created, g.created as gold_created,
       s.cancelled as source_cancelled, g.cancelled as gold_cancelled
from source_total s cross join gold_total g
where s.created <> g.created or s.cancelled <> g.cancelled
