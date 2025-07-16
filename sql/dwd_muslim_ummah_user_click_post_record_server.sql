--服务端埋点，带session_id

--埋点梳理:
-- 帖子曝光：event_name='button_click' & current_page_name='ummah' & button_name='ummah_post_expo'
-- 帖子点击：event_name='button_click' & current_page_name='ummah' & button_name='ummah_post_click'
-- 帖子点赞(pray)：
-- 主页：event_name='button_click' & current_page_name='ummah' & button_name='ummah_pray'
-- 图文：event_name='button_click' & current_page_name='postinfo' & button_name='postinfo_pray'
-- 视频：event_name='button_click' & current_page_name='postimage' & button_name='postimage_pray'
-- 帖子评论（comment)：
-- 图文：event_name='button_click' & current_page_name='postinfo' & button_name='postinfo_commentsend'
-- 视频：event_name='button_click' & current_page_name='postimage' & button_name='postimage_comment'

with buried as (
    select session_id
          ,user_id
          ,event_time
          ,get_json_object(ext_info, '$.post_id')           as post_id
          ,get_json_object(ext_info, '$.current_page_name') as current_page_name
          ,get_json_object(ext_info, '$.button_name')       as button_name
          ,get_json_object(ext_info, '$.ummah_tabtype')     as tab_type
          ,get_json_object(ext_info, '$.post_type')         as post_type
    from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
    where dt = '2025-06-26'
        and post_oper_type in (2, 3, 4, 5, 7)
    limit 10000
)

select t_expo.uuid               as uuid
      ,t_expo.user_id            as user_id
      ,t_expo.post_id            as post_id
      ,t_expo.tab_type           as tab_type
      ,t_expo.post_type          as post_type
      ,'1'                       as is_exposure
      ,t_expo.event_time         as exposure_time
      ,case when t_click.uuid is not null then 1 else 0 end   as is_click
      ,click_time
      ,case when t_pray.uuid is not null then 1 else 0 end   as is_pray
      ,pray_time
      ,case when t_comment.uuid is not null then 1 else 0 end  as is_comment
      ,comment_time
from (select session_id,user_id,source_id,post_id,operating_time,source_id,post_type
      from buried
      where post_oper_type = 2
) t_expo
-- 点击进详情页
left join (
    select session_id
          ,user_id
          ,post_id
          ,max(operating_time) as click_time
    from buried
    where post_oper_type = 3 or post_oper_type = 4
    group by session_id, user_id, post_id
) t_click
on t_expo.session_id=t_click.session_id and t_expo.user_id=t_click.user_id and t_expo.post_id=t_click.post_id
-- 点赞页
left join (
    select session_id
         ,user_id
         ,post_id
         ,max(operating_time) as pray_time
    from buried
    where post_oper_type = 5 and comment_id is null
    group by session_id, user_id, post_id
) t_pray
on t_expo.session_id=t_pray.session_id and t_expo.user_id=t_pray.user_id and t_expo.post_id=t_pray.post_id
-- 发评论成功
--todo: 图文视频评论，也需要评论发送成功。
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
on t_expo.uuid=t_comment.uuid and t_expo.user_id=t_comment.user_id




