-- 停留时长分布（按 user_id + item_id 粒度统计）
-- 输入：dt='{{dt}}'
-- 分桶（秒）：[0,2)、[2,5)、[5,30)、[30,60)、[60,120)、[120,180)、[180,300)、>=300
-- 统计：分桶下的 user+item 行数 cnt 与占比 ratio

-- 结果
-- dwell_bucket	cnt	ratio
-- [0,2)	79310	0.28021
-- [2,5)	63858	0.22562
-- [5,30)	101797	0.35966
-- [30,60)	20841	0.07363
-- [60,120)	10344	0.03654
-- [120,180)	2956	0.01044
-- [180,300)	1995	0.00704
-- >=300	1932	0.00682


with user_item_dwell as (
    select user_id,
           json_extract_string(ext_info, '$.post_id') as post_id,
           -- durations 单位：秒
           cast(json_extract_string(ext_info, '$.durations') as bigint) as durations_s
    from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
    where dt = '{{dt}}'
      and event_id = '1000003'
      and event_name = 'page_quit'
      and json_extract_string(ext_info, '$.current_page_name') in ('postimage', 'postinfo')
      and coalesce(json_extract_string(ext_info, '$.post_id'), '') != ''
      and coalesce(json_extract_string(ext_info, '$.durations'), '') != ''
      and user_id <> '-1'
      and user_id is not null
),
user_item_agg as (
    select user_id,
           post_id as item_id,
           sum(durations_s) as total_dwell_s
    from user_item_dwell
    where durations_s >= 0
    group by user_id, post_id
),
bucketed as (
    select
        case
            when total_dwell_s < 2   then '[0,2)'
            when total_dwell_s < 5   then '[2,5)'
            when total_dwell_s < 30  then '[5,30)'
            when total_dwell_s < 60  then '[30,60)'
            when total_dwell_s < 120 then '[60,120)'
            when total_dwell_s < 180 then '[120,180)'
            when total_dwell_s < 300 then '[180,300)'
            else '>=300'
        end as dwell_bucket
    from user_item_agg
),
dist as (
    select dwell_bucket,
           count(1) as cnt
    from bucketed
    group by dwell_bucket
)
select
    dwell_bucket,
    cnt,
    round(cnt * 1.0 / sum(cnt) over (), 6) as ratio
from dist
order by
    case dwell_bucket
        when '[0,2)' then 1
        when '[2,5)' then 2
        when '[5,30)' then 3
        when '[30,60)' then 4
        when '[60,120)' then 5
        when '[120,180)' then 6
        when '[180,300)' then 7
        when '>=300' then 8
        else 9
    end

