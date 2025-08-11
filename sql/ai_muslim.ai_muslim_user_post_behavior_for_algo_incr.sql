-- todo: comment，自己发评论算，在别人底下发不算，需剔除
insert overwrite table ai_muslim.ai_muslim_user_post_behavior_for_algo_incr partition(dt='2025-07-01')
select
    trace_id,
    session_id,
    scene,
    topic_name as tab,
    source,
    user_id,
    post_id,
    f_creator_id,
    f_content_type,
    is_exposure,
    exposure_timestamp,
    is_click,
    click_timestamp,
    is_praise,
    prase_timestamp,
    is_comment,
    comment_timestamp,
    null is_follow,
    null follow_timestamp,
    null is_favorate,
    null favorate_timestamp,
    null is_send_gift,
    null send_gift_timestamp,
    null is_negative_feedback,
    null negative_feedback_timestamp
from (
    select
        session_id as trace_id,
        session_id,
        'reco' as scene,
        max(source_id) as source_id,
        '-' as source,
        user_id,
        post_id,
        max(post_author_id) as f_creator_id,
        max(post_type) as f_content_type,
        sum(if(post_oper_type=2,1,0)) is_exposure,
        max(exposure_timestamp) as exposure_timestamp,
        max(is_click) is_click,
        max(click_timestamp) as click_timestamp,
        if(sum(is_praise)>0,1,0) is_praise,
        if(sum(is_praise)>0,max(prase_timestamp),null) prase_timestamp,
        if(max(is_comment)>0,1,0) is_comment,
        max(comment_timestamp) as comment_timestamp
    from (
        select *,concat('2025-07-01','_',user_id,'_',post_id,'_',sort_id) as session_id
        from (
            select user_id,post_id,source_id,post_author_id,post_type,post_oper_type,operating_time,
            if(post_oper_type=2,operating_time,null) as exposure_timestamp,
            if(post_oper_type=3 or post_oper_type=4,1,0) as is_click,
            if(post_oper_type=3 or post_oper_type=4,operating_time,null) as click_timestamp,
            if(post_oper_type=5,1,if(post_oper_type=6,-1,0)) as is_praise,
            if(post_oper_type=5,operating_time,null) as prase_timestamp,
            if(post_oper_type=7,1,0) as is_comment,
            if(post_oper_type=7,operating_time,null) as comment_timestamp,
            sum(if(post_oper_type=2,1,0)) over(partition by user_id,post_id order by operating_time) as sort_id
            from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
            where dt='2025-07-01'
        )a
    )b
  group by user_id,post_id,session_id
)t1
left join(
select f_field_1 as topic_name
       ,f_biz_code_id as topic_id
from ods_muslim.ods_yalla_muslim__sys_multilang_config_full
where dt = '2025-07-01'
and f_language = 1
group by f_field_1,f_biz_code_id
)t2
on t1.source_id=t2.topic_id;