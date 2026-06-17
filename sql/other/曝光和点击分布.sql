select a.dt as dt, category, pv, pv/daily_cnt as pv_rate, uv, uv/daily_user_cnt as user_rate
from (
    select dt, category, sum(c) as pv, count(distinct user_id) as uv
    from (
        select dt, user_id, c
            ,case
                when c < 10 then concat('0', cast(c as string))
                when 10 <= c and c < 20 then '1:10-20'
                when 20 <= c and c < 30 then '2:20-30'
                when 30 <= c and c < 40 then '3:30-40'
                when 40 <= c and c < 50 then '4:40-50'
                else '5:>=50' end category
            ,'total' as total
        from (
            select dt,user_id,count(1) c
            from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
            where dt between '{{start_date}}' and '{{end_date}}'
                and post_oper_type in (2) --曝光
--                and post_oper_type in (3,4) --点击
            group by dt, user_id
        ) t1
    ) t2
    group by dt, category
) a
left join (
    select dt, count(1) daily_cnt, count(distinct user_id) as daily_user_cnt
    from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
    where dt between '{{start_date}}' and '{{end_date}}'
                and post_oper_type in (2) --曝光
--                and post_oper_type in (3,4) --点击
    group by dt
) b
on a.dt=b.dt
order by a.dt, category asc
