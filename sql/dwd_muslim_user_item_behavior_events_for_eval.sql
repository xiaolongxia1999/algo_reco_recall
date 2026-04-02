-- 评估用：单日用户-item 行为明细（每次 page_quit 一行），含事件发生时间与单次停留时长
-- 与 dwd_muslim_user_item_dwell_from_buried 同源埋点，本脚本不做 user+item 聚合，便于按时间排序、按阈值筛选序列
-- 占位符: {{dt}}
-- 不选 uuid：部分 Doris 账号对该列无 Select 权限；离线评估链路未使用 uuid

with buried_page_quit as (
    select
        '{{dt}}' as dt,
        cast(user_id as bigint) as user_id,
        json_extract_string(ext_info, '$.post_id') as post_id,
        current_page_name,
        cast(json_extract_string(ext_info, '$.durations') as bigint) as dwell_seconds,
        event_time
    from dwd_muslim.dwd_muslim_sailfish_biz_buried_page_quit_explode_duration_incr
    where dt = '{{dt}}'
      and event_name = 'page_quit'
      and current_page_name in ('postimage', 'postinfo')
      and coalesce(json_extract_string(ext_info, '$.post_id'), '') <> ''
      and coalesce(json_extract_string(ext_info, '$.durations'), '') <> ''
      and user_id is not null
      and user_id <> '-1'
)

select user_id
     , post_id                                                           as item_id
     , dwell_seconds
     , event_time
     , current_page_name
from buried_page_quit
where dwell_seconds >= 0
