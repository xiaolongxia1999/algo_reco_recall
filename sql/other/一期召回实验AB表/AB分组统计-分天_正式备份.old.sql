with exp as
(
    select userid, response_strategyflag as grp
    from ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode
    where dt between '{{start_date}}' and '{{end_date}}'
        and scenario='post_recommend'
        --and response_strategyflag in ("post-old-a", "post-old-a'", "post-old-b")     --todo:进入的实验组,需手动填
    group by userid, response_strategyflag
) ,daily_behave as
(
    select dt, grp, user_id, post_id, action_type
    from (
        select dt,user_id,post_id, post_oper_type as action_type    --2:曝光,3或4:点击
        from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
        where dt between '{{start_date}}' and '{{end_date}}'
            and post_oper_type in (2, 3, 4) --todo:确认下is_exposure=0怎么来的。为什么有曝光=0，浏览为1的。
        union all
        --todo: 点赞对不上(07-01,数分25.5万,此处仅23.9万),参考数分sql，还缺一块
        select dt, prayer as user_id, post_id, 5 as action_type --5:点赞
        from (
            select dt, prayer, post_id, if(to_date(create_time)=dt, 1, 0) as pray_the_day   --当天点赞
            from ods_muslim.ods_muslim_ummah__ummah_pray_post_full --todo:为什么还有帖子点赞
            where dt between '{{start_date}}' and '{{end_date}}'
        ) t1
        where pray_the_day = 1
        group by dt,prayer,post_id
        union all
        --todo: 不加parent_comment_id,能和数分对上
        select dt, comment_author as user_id, post_id, 7 as action_type  --7:评论
        from (
            select dt, comment_author, post_id, if(to_date(create_time)=dt, 1, 0) as comment_the_day   --当天评论
            from ods_muslim.ods_muslim_ummah__ummah_comment_full
            where dt between '{{start_date}}' and '{{end_date}}'
                and (parent_comment_id is null or parent_comment_id='')  --todo:一级评论。确认数分的1.9万评论是否包含当天所有一二级评论,为啥要用current_date
        ) t2
        where comment_the_day=1
        group by dt,comment_author,post_id

    ) t_0
    left join exp
    on t_0.user_id=exp.userid
), page_stay_time as (
    --ummah页面停留时长
    select dt as dt1, grp as grp1
          ,sum(durations) as total_durations    --总播放时长
          ,sum(ummah_durations) as ummah_durations    --ummah页面停留时长
          ,sum(postinfo_durations) as postinfo_durations    --帖子停留时长
          ,sum(postimage_durations) as postimage_durations    --图文和视频停留时长
--          ,PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY durations) AS total_durations_p95
--          ,PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ummah_durations) AS ummah_durations_p95
--          ,PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY postinfo_durations) AS postinfo_durations_p95
--          ,PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY postimage_durations) AS postimage_durations_p95

    from (
        select dt,user_id,grp
              ,if(durations is not null, durations, 0.0) as durations
              ,if(durations is not null, ummah_durations, 0.0) as ummah_durations
              ,if(durations is not null, postinfo_durations, 0.0) as postinfo_durations
              ,if(durations is not null, postimage_durations, 0.0) as postimage_durations
        from (
            select dt
                  ,user_id
                  ,sum(if(durations is not null, durations, 0.0)) as durations  --ummah feed流各页面总时长
                  ,sum(if(durations is not null and current_page_name='ummah', durations, 0.0)) as ummah_durations
                  ,sum(if(durations is not null and current_page_name='postinfo', durations, 0.0)) as postinfo_durations
                  ,sum(if(durations is not null and current_page_name='postimage', durations, 0.0)) as postimage_durations
            from dwd_muslim.dwd_muslim_sailfish_biz_buried_page_quit_explode_duration_incr
            where dt between '{{start_date}}' and '{{end_date}}'
            and current_page_name in ('ummah', 'postinfo', 'postimage')  --各页面时长加总，todo:tab页可能也要带上，following页是否要消除
            group by dt, user_id
        ) t_s1
        left join exp
        on t_s1.user_id=exp.userid
    ) t_s2
    group by dt, grp
)
--, video_play_time as (
--    --视频播放时长
--    select dt as dt1, grp as grp1
--          ,sum(durations) as total_durations    --总播放时长
--          ,sum(play)      as play_user_count     --有播放记录人数
--    from (
--        select dt,user_id,grp,play
--              ,if(durations is not null, durations, 0.0) as durations
--        from (
--            select dt
--                  ,user_id
--                  ,sum(coalesce(get_json_double(ext_info, '$.durations'), 0.0))  as durations  --todo:处理(1.限制最大3min;2.聚合时取分位数）
--                  ,1 as play
--            from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
--            where dt between '{{start_date}}' and '{{end_date}}'
--                and event_name='page_quit'
--                and get_json_string(ext_info, '$.current_page_name')='postimage'    --todo:确定postimage是视频，没有postvideo?
--            group by dt, user_id
--        ) t_v1
--        left join exp
--        on t_v1.user_id=exp.userid
--    ) t_v2
--    group by dt, grp
--)


select
      --pv
     pv.dt                      as `活跃日期`
    ,pv.grp                     as `实验分组`
    ,`曝光数(uv)`
    ,`浏览数(uv)`
    ,`评论数(uv)`
    ,`点赞数(uv)`
    ,`曝光数(pv)`
    ,`浏览数(pv)`
    ,`评论数(pv)`
    ,`点赞数(pv)`
    --uv
    ,round( `曝光浏览率(uv)`, 4) as `曝光浏览率(uv)`
    ,round( `曝光评论率(uv)`, 4) as `曝光评论率(uv)`
    ,round( `曝光点赞率(uv)`, 4) as `曝光点赞率(uv)`
    ,round( `曝光浏览率(pv)`, 4) as `曝光浏览率(pv)`
    ,round( `曝光评论率(pv)`, 4) as `曝光评论率(pv)`
    ,round( `曝光点赞率(pv)`, 4) as `曝光点赞率(pv)`
    --人均量
    ,`曝光数(pv)` / `曝光数(uv)`  as `人均曝光数`
    ,`浏览数(pv)` / `曝光数(uv)`  as `人均浏览数`
    ,`评论数(pv)` / `曝光数(uv)`  as `人均评论数`
    ,`点赞数(pv)` / `曝光数(uv)`  as `人均点赞数`
    --ummah模块(页面+帖子+图片视频)停留时长
    ,stay_user_count                                  as `ummah页停留人数`
    ,round(pst.total_durations / `曝光数(uv)`, 2)      as `人均ummah模块停留时长(所有曝光用户)-ummah页+文本/图文/视频帖子详情页`
    ,round(pst.total_durations / stay_user_count, 2)  as `人均ummah模块停留时长(有停留用户)-ummah页+文本/图文/视频帖详情页`
    --ummah模块(页面)停留时长
    ,round(pst.ummah_durations / `曝光数(uv)`, 2)      as `人均ummah模块停留时长(所有曝光用户)-仅ummah页`
    ,round(pst.ummah_durations / stay_user_count, 2)  as `人均ummah模块停留时长(有停留用户)-仅ummah页`
    --ummah模块(页面)停留时长
    ,round(pst.postinfo_durations / `曝光数(uv)`, 2)      as `人均ummah模块停留时长(所有曝光用户)-文本帖详情页`
    ,round(pst.postinfo_durations / stay_user_count, 2)  as `人均ummah页停留时长(有停留用户)-文本帖详情页`
    --ummah模块(页面)停留时长
    ,round(pst.postimage_durations / `曝光数(uv)`, 2)      as `人均ummah模块停留时长(所有曝光用户)-图文视频帖详情页`
    ,round(pst.postimage_durations / stay_user_count, 2)  as `人均ummah页停留时长(有停留用户)-图文视频帖详情页`
--    --ummah模块各分位数停留时长
--    ,total_durations_p95                                  as `人均ummah模块停留时长(所有曝光用户)95分位-全部`
--    ,ummah_durations_p95                                  as `人均ummah模块停留时长(所有曝光用户)95分位-ummah页`
--    ,postinfo_durations_p99                               as `人均ummah模块停留时长(所有曝光用户)95分位-文本帖详情页`
--    ,postimage_durations_p99                              as `人均ummah模块停留时长(所有曝光用户)95分位-图文/视频帖详情页`
--    --视频播放时长
--    ,play_user_count                                  as `视频播放人数`
--    ,round(vpt.total_durations / `曝光数(uv)`, 2)      as `人均视频播放时长(所有曝光用户)`
--    ,round(vpt.total_durations / play_user_count, 2)  as `人均视频播放时长(有播放用户)`
from (
    --pv
    select
         dt
        ,grp
        ,exposure_cnt               as `曝光数(pv)`
        ,click_cnt                  as `浏览数(pv)`
        ,pray_cnt                   as `点赞数(pv)`
        ,comment_cnt                as `评论数(pv)`
        ,click_cnt   / exposure_cnt as `曝光浏览率(pv)`
        ,pray_cnt    / exposure_cnt as `曝光点赞率(pv)`
        ,comment_cnt / exposure_cnt as `曝光评论率(pv)`
    from (
        select
              dt
             ,grp
             ,sum(if(action_type=2,1,0))                        as exposure_cnt
             ,sum(if(action_type=3 or action_type=4,1,0))       as click_cnt
             ,sum(if(action_type=5,1,0))                        as pray_cnt
             ,sum(if(action_type=7,1,0))                        as comment_cnt
        from daily_behave
        group by dt,grp
    ) pv0
) pv
left join (
    --uv
    --todo: 07-01，人数与数分都对不上（除浏览数）
    select dt                               as dt1
          ,grp
          ,count(distinct user_id)                   as `曝光数(uv)`
          ,sum(is_click)                    as `浏览数(uv)`
          ,sum(is_pray)                     as `点赞数(uv)`
          ,sum(is_comment)                  as `评论数(uv)`
          ,sum(is_click) / count(1)         as `曝光浏览率(uv)`
          ,sum(is_pray) / count(1)          as `曝光点赞率(uv)`
          ,sum(is_comment) / count(1)       as `曝光评论率(uv)`
    from (
        select
                dt
               ,grp
               ,user_id
               ,max(if(action_type=3 or action_type=4,1,0))   as is_click
               ,max(if(action_type=5,1,0))                    as is_pray
               ,max(if(action_type=7,1,0))                    as is_comment
          from daily_behave
          group by dt, grp, user_id
    ) t1
    group by dt,grp
) uv
on pv.dt=uv.dt1 and pv.grp=uv.grp
left join page_stay_time pst
on pv.dt=pst.dt1 and pv.grp=pst.grp1

--left join video_play_time vpt
--on pv.dt=vpt.dt1 and pv.grp=vpt.grp1

order by dt, pv.grp asc
