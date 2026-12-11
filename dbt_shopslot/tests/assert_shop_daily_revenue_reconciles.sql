-- 대사(reconciliation): 어제까지의 거래 합계가 일일 집계 합계와 같아야 한다.
-- 매장 영업 기간 밖 날짜의 거래는 집계의 날짜 뼈대에 없어서 조용히 빠질 수 있다. 그 경우 여기서 걸린다.
with fact_total as (
    select coalesce(sum(signed_amount_krw), 0) as net
    from {{ ref('fact_payment_transactions') }}
    where transaction_date < current_date()
),
daily_total as (
    select coalesce(sum(net_revenue_krw), 0) as net
    from {{ ref('shop_daily_revenue') }}
)
select f.net as fact_net, d.net as daily_net
from fact_total f cross join daily_total d
where f.net <> d.net
