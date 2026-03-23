-- 根据「用户日志行为（全埋点表）」按 用户 + item(帖子 post_id) 统计停留时长
-- 来源表: ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
-- 规则见 sql/meta.md：
--   page_visit + event_id=1000003；视频页 postimage / 帖子详情 postinfo；时长字段 durations（在 ext_info JSON 内）
-- 占位符: {{dt}}
-- Doris 解析 JSON 使用 json_extract_string(json_str, path)；老版本若无此函数可试 get_json_string(ext_info, '$.post_id')
-- 说明: durations 单位以埋点为准（本次确认为秒）；若 JSON 路径不同请改路径参数

with buried_page_visit as (
    select user_id
         ,json_extract_string(ext_info, '$.post_id')              as post_id
         ,json_extract_string(ext_info, '$.current_page_name')    as current_page_name
         -- durations 单位：秒
         ,cast(json_extract_string(ext_info, '$.durations') as bigint) as durations_s
         ,event_time
         ,uuid
    from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
    where dt = '{{dt}}'
      and event_id = '1000003'
      and event_name = 'page_quit'
      and json_extract_string(ext_info, '$.current_page_name') in ('postimage', 'postinfo')
      and coalesce(json_extract_string(ext_info, '$.post_id'), '') != ''
      and coalesce(json_extract_string(ext_info, '$.durations'), '') != ''
      and user_id <> '-1'
      and user_id is not null
    limit 5000
)

select user_id
     ,post_id                                                           as item_id
     ,sum(durations_s)                                                  as total_dwell_s
     ,sum(if(current_page_name = 'postinfo', durations_s, 0))           as dwell_post_detail_s
     ,sum(if(current_page_name = 'postimage', durations_s, 0))          as dwell_video_page_s
     ,count(1)                                                          as page_visit_cnt
     ,max(durations_s)                                                  as max_single_dwell_s
from buried_page_visit
where durations_s >= 0
group by user_id
       ,post_id
order by user_id, post_id
