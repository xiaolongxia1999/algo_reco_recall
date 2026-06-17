--ummah入口下的详情统计


-- 曝光漏斗转化
with buried as (
    select uuid
          ,user_id
          ,event_time
          ,get_json_object(ext_info, '$.post_id')           as post_id
          ,get_json_object(ext_info, '$.current_page_name') as current_page_name
          ,get_json_object(ext_info, '$.button_name')       as button_name
          ,get_json_object(ext_info, '$.ummah_tabtype')     as tab_type
          ,get_json_object(ext_info, '$.post_type')         as post_type
    from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
    where dt = '2025-06-26'
        and event_name='button_click'
        --todo:除了for you页面,其他也需要,
        and get_json_object(ext_info, '$.current_page_name') in ('ummah', 'postinfo', 'postimage')
        and get_json_object(ext_info, '$.button_name') in ('ummah_post_expo', 'ummah_post_click', 'ummah_pray',
            'postinfo_pray', 'postimage_pray', 'postinfo_comment', 'postimage_comment')
    --limit 10000
)

select   session_cnt
        ,uv_expo
        ,pv_expo
        ,click_num
        ,pray_num
        ,comment_num
        ,click_num   / pv_expo  as click_rate
        ,pray_num    / pv_expo  as pray_rate
        ,comment_num / pv_expo  as comment_rate
from (
    select count(distinct uuid) as session_cnt
      ,count(distinct user_id)  as uv_expo
      ,count(1)                 as pv_expo
      ,sum(is_click)            as click_num
      ,sum(is_pray)             as pray_num
      ,sum(is_comment)          as comment_num
from (
    select t_expo.uuid                                              as uuid
           , t_expo.user_id                                         as user_id
           , t_expo.post_id                                         as post_id
           , t_expo.tab_type                                        as tab_type
           , t_expo.post_type                                       as post_type
           , '1'                                                    as is_exposure
           , t_expo.event_time                                      as exposure_time
           , case when t_click.uuid is not null then 1 else 0 end   as is_click
           , click_time
           , case when t_pray.uuid is not null then 1 else 0 end    as is_pray
           , pray_time
           , case when t_comment.uuid is not null then 1 else 0 end as is_comment
           , comment_time
      from (select uuid, user_id, event_time, post_id, tab_type, post_type
            from buried
            where current_page_name = 'ummah'
              and button_name = 'ummah_post_expo') t_expo
-- 点击进详情页
               left join (
                    select uuid, user_id, max(event_time) as click_time
                          from buried
                          where current_page_name = 'ummah'
                            and button_name = 'ummah_post_click'
                          group by uuid, user_id
               ) t_click
               on t_expo.uuid = t_click.uuid and t_expo.user_id = t_click.user_id
               -- 点赞页
               left join (
                    select uuid,user_id,max(event_time) as pray_time
                    from (
                        select uuid,user_id,event_time
                        from buried
                        where current_page_name='ummah' and button_name='ummah_pray'

                        union all
                        select uuid,user_id,event_time
                        from buried
                        where current_page_name='postinfo' and button_name='postinfo_pray'

                        union all
                        select uuid,user_id,event_time
                        from buried
                        where current_page_name='postimage' and button_name='postimage_pray'
                    ) tp1
                    group by uuid,user_id
               ) t_pray
               -- 发评论成功
               on t_expo.uuid = t_pray.uuid and t_expo.user_id = t_pray.user_id
               left join (
                          select uuid, user_id, max(event_time) as comment_time
                          from (select uuid, user_id, event_time
                                from buried
                                where current_page_name = 'postinfo'
                                  and button_name = 'postinfo_commentsend'

                                union all

                                select uuid, user_id, event_time
                                from buried
                                where current_page_name = 'postimage'
                                  and button_name = 'postimage_comment'
                          ) tc
                          group by uuid, user_id
               ) t_comment
               on t_expo.uuid = t_comment.uuid and t_expo.user_id = t_comment.user_id
    ) t1
) t2
