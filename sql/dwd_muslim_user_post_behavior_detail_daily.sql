-- 用户-帖子行为明细（按天）：社区行为 + 全埋点停留时长
--
-- 口径：
-- 1) 社区行为日志（ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode）
--    post_oper_type in (3,4,5,7,8,9,10) 视为行为发生；按 user_id + post_id 聚合成是否发生（0/1）
--    operating_time 原始为毫秒，这里统一转秒保存（*_ts_s）
-- 2) 全埋点（ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr）
--    page_quit + event_id=1000003 + current_page_name in ('postimage','postinfo')
--    ext_info.durations 单位：秒；仅统计 durations>0
--
-- 占位符：{{dt}} （yyyy-MM-dd）

with oper as (
    select
        '{{dt}}' as dt,
        cast(user_id as bigint) as user_id,
        cast(post_id as string) as post_id,

        max(if(post_oper_type = 3, 1, 0))  as is_view_post_detail,
        max(if(post_oper_type = 4, 1, 0))  as is_view_pic_detail,
        max(if(post_oper_type = 5, 1, 0))  as is_praise,
        max(if(post_oper_type = 7, 1, 0))  as is_comment,
        max(if(post_oper_type = 8, 1, 0))  as is_share,
        max(if(post_oper_type = 9, 1, 0))  as is_report,
        max(if(post_oper_type = 10, 1, 0)) as is_block,

        -- 各行为发生时间（取当日最后一次），转成秒
        cast(max(if(post_oper_type = 3, operating_time, null)) / 1000 as bigint)  as view_post_detail_ts_s,
        cast(max(if(post_oper_type = 4, operating_time, null)) / 1000 as bigint)  as view_pic_detail_ts_s,
        cast(max(if(post_oper_type = 5, operating_time, null)) / 1000 as bigint)  as praise_ts_s,
        cast(max(if(post_oper_type = 7, operating_time, null)) / 1000 as bigint)  as comment_ts_s,
        cast(max(if(post_oper_type = 8, operating_time, null)) / 1000 as bigint)  as share_ts_s,
        cast(max(if(post_oper_type = 9, operating_time, null)) / 1000 as bigint)  as report_ts_s,
        cast(max(if(post_oper_type = 10, operating_time, null)) / 1000 as bigint) as block_ts_s
    from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
    where dt = '{{dt}}'
      and post_oper_type in (3,4,5,7,8,9,10)
      and user_id is not null
      and cast(user_id as string) <> '-1'
      and post_id is not null
      and cast(post_id as string) <> ''
    group by user_id, post_id
),

buried_page_quit as (
    select
        '{{dt}}' as dt,
        cast(user_id as bigint) as user_id,
        json_extract_string(ext_info, '$.post_id') as post_id,
        json_extract_string(ext_info, '$.current_page_name') as current_page_name,
        cast(json_extract_string(ext_info, '$.durations') as bigint) as durations_s
    from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
    where dt = '{{dt}}'
      and event_id = '1000003'
      and event_name = 'page_quit'
      and json_extract_string(ext_info, '$.current_page_name') in ('postimage', 'postinfo')
      and coalesce(json_extract_string(ext_info, '$.post_id'), '') <> ''
      and coalesce(json_extract_string(ext_info, '$.durations'), '') <> ''
      and user_id is not null
      and user_id <> '-1'
),

dwell as (
    select
        dt,
        user_id,
        post_id,
        sum(if(durations_s > 0, durations_s, 0)) as total_dwell_s,
        sum(if(current_page_name = 'postinfo' and durations_s > 0, durations_s, 0)) as dwell_post_detail_s,
        sum(if(current_page_name = 'postimage' and durations_s > 0, durations_s, 0)) as dwell_video_page_s
    from buried_page_quit
    where durations_s is not null
      and durations_s >= 0
    group by dt, user_id, post_id
)

select
    coalesce(o.dt, d.dt) as dt,
    coalesce(o.user_id, d.user_id) as user_id,
    coalesce(o.post_id, d.post_id) as post_id,

    coalesce(o.is_view_post_detail, 0) as is_view_post_detail,
    coalesce(o.is_view_pic_detail, 0)  as is_view_pic_detail,
    coalesce(o.is_praise, 0)           as is_praise,
    coalesce(o.is_comment, 0)          as is_comment,
    coalesce(o.is_share, 0)            as is_share,
    coalesce(o.is_report, 0)           as is_report,
    coalesce(o.is_block, 0)            as is_block,

    o.view_post_detail_ts_s,
    o.view_pic_detail_ts_s,
    o.praise_ts_s,
    o.comment_ts_s,
    o.share_ts_s,
    o.report_ts_s,
    o.block_ts_s,

    case
        when coalesce(d.total_dwell_s, 0) >= 5 then coalesce(d.total_dwell_s, 0)
        else 0
    end                                as total_dwell_s,
    coalesce(d.dwell_post_detail_s, 0)  as dwell_post_detail_s,
    coalesce(d.dwell_video_page_s, 0)   as dwell_video_page_s
from oper o
full outer join dwell d
    on o.dt = d.dt
   and o.user_id = d.user_id
   and o.post_id = d.post_id

-- 用户-帖子行为明细（按天）：社区行为 + 全埋点停留时长
--
-- 口径：
-- 1) 社区行为日志（ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode）
--    post_oper_type in (3,4,5,7,8,9,10) 视为行为发生；按 user_id + post_id 聚合成是否发生（0/1）
--    operating_time 原始为毫秒，这里统一转秒保存（*_ts_s）
-- 2) 全埋点（ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr）
--    page_quit + event_id=1000003 + current_page_name in ('postimage','postinfo')
--    ext_info.durations 单位：秒；仅统计 durations>0
--
-- 占位符：{{dt}} （yyyy-MM-dd）

with oper as (
    select
        '{{dt}}' as dt,
        cast(user_id as bigint) as user_id,
        cast(post_id as string) as post_id,

        max(if(post_oper_type = 3, 1, 0))  as is_view_post_detail,
        max(if(post_oper_type = 4, 1, 0))  as is_view_pic_detail,
        max(if(post_oper_type = 5, 1, 0))  as is_praise,
        max(if(post_oper_type = 7, 1, 0))  as is_comment,
        max(if(post_oper_type = 8, 1, 0))  as is_share,
        max(if(post_oper_type = 9, 1, 0))  as is_report,
        max(if(post_oper_type = 10, 1, 0)) as is_block,

        -- 各行为发生时间（取当日最后一次），转成秒
        cast(max(if(post_oper_type = 3, operating_time, null)) / 1000 as bigint)  as view_post_detail_ts_s,
        cast(max(if(post_oper_type = 4, operating_time, null)) / 1000 as bigint)  as view_pic_detail_ts_s,
        cast(max(if(post_oper_type = 5, operating_time, null)) / 1000 as bigint)  as praise_ts_s,
        cast(max(if(post_oper_type = 7, operating_time, null)) / 1000 as bigint)  as comment_ts_s,
        cast(max(if(post_oper_type = 8, operating_time, null)) / 1000 as bigint)  as share_ts_s,
        cast(max(if(post_oper_type = 9, operating_time, null)) / 1000 as bigint)  as report_ts_s,
        cast(max(if(post_oper_type = 10, operating_time, null)) / 1000 as bigint) as block_ts_s
    from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
    where dt = '{{dt}}'
      and post_oper_type in (3,4,5,7,8,9,10)
      and user_id is not null
      and cast(user_id as string) <> '-1'
      and post_id is not null
      and cast(post_id as string) <> ''
    group by user_id, post_id
),

buried_page_quit as (
    select
        '{{dt}}' as dt,
        cast(user_id as bigint) as user_id,
        json_extract_string(ext_info, '$.post_id') as post_id,
        json_extract_string(ext_info, '$.current_page_name') as current_page_name,
        cast(json_extract_string(ext_info, '$.durations') as bigint) as durations_s
    from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
    where dt = '{{dt}}'
      and event_id = '1000003'
      and event_name = 'page_quit'
      and json_extract_string(ext_info, '$.current_page_name') in ('postimage', 'postinfo')
      and coalesce(json_extract_string(ext_info, '$.post_id'), '') <> ''
      and coalesce(json_extract_string(ext_info, '$.durations'), '') <> ''
      and user_id is not null
      and user_id <> '-1'
),

dwell as (
    select
        dt,
        user_id,
        post_id,
        sum(if(durations_s > 0, durations_s, 0)) as total_dwell_s,
        sum(if(current_page_name = 'postinfo' and durations_s > 0, durations_s, 0)) as dwell_post_detail_s,
        sum(if(current_page_name = 'postimage' and durations_s > 0, durations_s, 0)) as dwell_video_page_s
    from buried_page_quit
    where durations_s is not null
      and durations_s >= 0
    group by dt, user_id, post_id
)

select
    coalesce(o.dt, d.dt) as dt,
    coalesce(o.user_id, d.user_id) as user_id,
    coalesce(o.post_id, d.post_id) as post_id,

    coalesce(o.is_view_post_detail, 0) as is_view_post_detail,
    coalesce(o.is_view_pic_detail, 0)  as is_view_pic_detail,
    coalesce(o.is_praise, 0)           as is_praise,
    coalesce(o.is_comment, 0)          as is_comment,
    coalesce(o.is_share, 0)            as is_share,
    coalesce(o.is_report, 0)           as is_report,
    coalesce(o.is_block, 0)            as is_block,

    o.view_post_detail_ts_s,
    o.view_pic_detail_ts_s,
    o.praise_ts_s,
    o.comment_ts_s,
    o.share_ts_s,
    o.report_ts_s,
    o.block_ts_s,

    case
        when coalesce(d.total_dwell_s, 0) >= 5 then coalesce(d.total_dwell_s, 0)
        else 0
    end                                as total_dwell_s,
    coalesce(d.dwell_post_detail_s, 0)  as dwell_post_detail_s,
    coalesce(d.dwell_video_page_s, 0)   as dwell_video_page_s
from oper o
full outer join dwell d
    on o.dt = d.dt
   and o.user_id = d.user_id
   and o.post_id = d.post_id
;

