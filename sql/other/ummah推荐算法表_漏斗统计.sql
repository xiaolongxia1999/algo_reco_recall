with user_behavior as (
    select dt, strategy, user_id, is_exposure, is_click, is_pray, is_comment
    from (
        select dt, user_id, is_exposure, is_click, is_pray, is_comment
        from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr
        where dt between '2025-08-10' and '2025-08-17'
    ) t1
    left join (
        select userid,response_strategyflag
        from ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode
        where dt between '2025-08-10' and '2025-08-17'
            --todo: 过滤条件，慎重。确定下scenario字段和response_strategyflag
            --and scenario in ('post_recommend')  --帖子推荐(视频时长时要考虑视频推荐)
            and response_strategyflag in ('post-new', 'post-old')
        group by userid,response_strategyflag
    ) t_exp
    on t1.user_id=t_exp.user_id
)

--        --todo:统计下,是否有一个用户属于2个策略的
--        select userid, exp
--        from (
--                select userid,count(distinct response_strategyflag) as c_exp
--                from ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode
--                where dt between '2025-08-10' and '2025-08-10'
--                    --todo: 过滤条件，慎重。确定下scenario字段和response_strategyflag
--                    --and scenario in ('post_recommend')  --帖子推荐(视频时长时要考虑视频推荐)
--                    and response_strategyflag in ('post-new', 'post-old')
--                group by userid
--        ) tt
--        where c_exp > 1
--        limit 10



select
      --pv
     dt as 活跃日期
    ,`曝光人数(uv)`
    ,`曝光次数`
    ,`浏览数(uv)`
    ,`浏览数(pv)`
    ,`评论数(uv)`
    ,`评论数(pv)`
    ,`点赞数(uv)`
    ,`点赞数(pv)`
    --uv
    ,round( `曝光浏览率(uv)`, 4) AS `曝光浏览率(uv)`
    ,round( `曝光评论率(uv)`, 4) AS `曝光评论率(uv)`
    ,round( `曝光点赞率(uv)`, 4) AS `曝光点赞率(uv)`
    ,round( `曝光浏览率(pv)`, 4) AS `曝光浏览率(pv)`
    ,round( `曝光评论率(pv)`, 4) AS `曝光评论率(pv)`
    ,round( `曝光点赞率(pv)`, 4) AS `曝光点赞率(pv)`
    --人均量
    round(`曝光次数`   / `曝光人数(uv)`,4)    AS `人均曝光量`
    round(`浏览数(pv)` / `曝光人数(uv)`,4)    AS `人均浏览量`
    round(`评论数(pv)` / `曝光人数(uv)`,4)    AS `人均评论量`
    round(`点赞数(pv)` / `曝光人数(uv)`,4)    AS `人均点赞量`
from (
    --pv
    select
          dt
         --, count(distinct post_id)            AS `帖子数(去重)`
         , sum(is_exposure)                   as `曝光次数`
         , sum(is_praise)                     as `点赞数(pv)`
         , sum(is_click)                      as `浏览数(pv)`
         , sum(is_comment)                    as `评论数(pv)`
         , sum(is_click) / sum(is_exposure)   AS `曝光浏览率(pv)`
         , sum(is_praise) / sum(is_exposure)  AS `曝光点赞率(pv)`
         , sum(is_comment) / sum(is_exposure) AS `曝光评论率(pv)`
    from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr
    where dt between '2025-08-10' and '2025-08-17'
    -- and is_exposure = 1
    group by dt
) pv
inner join (
    --uv
    select dt as dt1
          ,count(user_id)                   as `曝光人数(uv)`
          ,sum(is_click)                    as `浏览数(uv)`
          ,sum(is_praise)                   as `点赞数(uv)`
          ,sum(is_comment)                  as `评论数(uv)`
          ,sum(is_click) / count(1)         as `曝光浏览率(uv)`
          ,sum(is_praise) / count(1)        as `曝光点赞率(uv)`
          ,sum(is_comment) / count(1)       as `曝光评论率(uv)`
    from (
        select
                dt
               , user_id
               , max(is_click)   as is_click
               , max(is_praise)  as is_praise
               , max(is_comment) as is_comment
          from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr
          where dt between '2025-08-10' and '2025-08-17'
          group by dt, user_id
             -- and is_exposure = 1
    ) t1
    group by dt
) uv
on pv.dt=uv.dt1
order by dt asc
