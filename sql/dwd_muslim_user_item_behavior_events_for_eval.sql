-- 评估用：单日用户-item 行为明细（每次 page_quit 一行），含事件发生时间与单次停留时长
-- 与 dwd_muslim_user_item_dwell_from_buried 同源埋点，本脚本不做 user+item 聚合，便于按时间排序、按阈值筛选序列
-- 占位符: {{dt}}

with buried_page_visit as (
    select user_id
         , json_extract_string(ext_info, '$.post_id')                         as post_id
         , json_extract_string(ext_info, '$.current_page_name')               as current_page_name
         , cast(json_extract_string(ext_info, '$.durations') as bigint)      as dwell_seconds
         , event_time
         , uuid
    from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
    where dt = '{{dt}}'
      and event_id = '1000003'
      and event_name = 'page_quit'
      and json_extract_string(ext_info, '$.current_page_name') in ('postimage', 'postinfo')
      and coalesce(json_extract_string(ext_info, '$.post_id'), '') != ''
      and coalesce(json_extract_string(ext_info, '$.durations'), '') != ''
      and user_id <> '-1'
      and user_id is not null
)

select user_id
     , post_id                                                           as item_id
     , dwell_seconds
     , event_time
     , current_page_name
     , uuid
from buried_page_visit
where dwell_seconds >= 0
