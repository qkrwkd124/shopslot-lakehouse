-- 일일 Gold 두 모델의 grain(매장 × 날짜 = 1행)이 지켜지는지 확인한다.
-- 날짜 뼈대(sequence/explode)나 조인이 잘못되면 같은 매장·날짜가 두 줄이 될 수 있다.
select 'shop_daily_revenue' as model, shop_id, report_date, count(*) as row_count
from {{ ref('shop_daily_revenue') }}
group by shop_id, report_date
having count(*) > 1

union all

select 'shop_daily_booking_metrics' as model, shop_id, report_date, count(*) as row_count
from {{ ref('shop_daily_booking_metrics') }}
group by shop_id, report_date
having count(*) > 1
