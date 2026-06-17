
--设备类型点击率统计
select t_expo.dt as dt
      ,t_expo.device_type as device_type
      ,case t_expo.device_type
            when 1 then '安卓'
            when 2 then 'ios'
            when 4 then '鸿蒙'
            else '其他' end as device_type_name
      ,expo_num
      ,click_num
      ,round(click_num / expo_num, 4) as click_rate
from (
    select dt, device_type, count(1) as expo_num
    from ods_kafka_yalla_muslim_chpostoperating_incr_explode
    where
        (dt between '{{start}}' and '{{end}}')
        and post_oper_type=2
    group by dt,device_type
) t_expo
left join (
    select dt, device_type, count(1) as click_num
    from ods_kafka_yalla_muslim_chpostoperating_incr_explode
    where
        (dt between '{{start}}' and '{{end}}')
        and (post_oper_type=3 or post_oper_type=4)
    group by dt,device_type
) t_click
on t_expo.dt=t_click.dt and t_expo.device_type=t_click.device_type
order by t_expo.dt, t_expo.device_type asc

--有无会话统计
SELECT dt, has_session, count(1) c
from (
  select dt,case when session_id is not null then '有session' else '无session' end as has_session
  from ods_kafka_yalla_muslim_chpostoperating_incr_explode
  where dt between '{{start}}' and '{{end}}'
) t1
group by dt,has_session
order by dt,has_session asc


--有无会话统计<分版本>
SELECT dt as `日期`
      ,app_version `app版本`
      ,has_session as `有无session_id`
      , count(1) as `曝光数`
from (
  select dt,app_version,case when session_id is not null then '有session' else '无session' end as has_session
  from ods_kafka_yalla_muslim_chpostoperating_incr_explode
  where dt between '{{start}}' and '{{end}}'
) t1
group by dt,app_version,has_session
order by dt,app_version,has_session asc


--有无会话统计<分版本>
SELECT dt as `日期`
      ,app_version `app版本`
      ,has_session as `有无session_id`
      , count(1) as `曝光数`
from (
  select dt,app_version,case when session_id is not null then '有session' else '无session' end as has_session
  from ods_kafka_yalla_muslim_chpostoperating_incr_explode
  where dt between '{{start}}' and '{{end}}'
) t1
group by dt,app_version,has_session
order by dt,app_version,has_session asc

--有无会话统计<分设备>
SELECT dt as `日期`
      ,'{{app_version}}' as `app版本`
      ,case post_oper_type
        when 2 then '曝光'
        when 3 then '浏览帖子详情'
        when 4 then '浏览图片详情'
        when 5 then '点赞'
        when 6 then '取消点赞'
        when 7 then '评论'
        when 8 then '分享'
        when 9 then '举报'
        when 10 then '屏蔽'
        else '其他' end as `行为类型`
      ,case device_type when 1 then '安卓' when 2 then '苹果' when '4' then '鸿蒙' else '其他' end  as `设备类型`
      ,has_session as `有无session`
      ,count(1) as `曝光数`
      ,sum() over(partition by dt,post_oper_type,device_type) as `总数`
      ,round(count(1) / sum() over(partition by dt,post_oper_type,device_type) as `占比(%)`
      --todo: 窗口函数获取占比
from (
  select dt,post_oper_type,device_type,case when session_id is not null then '有session' else '无session' end as has_session
    ,1 as mark
--    ,if(session_id is not null, 1, 0) as mark1
--    ,if(session_id is not null, 0, 1) as mark2
  from ods_kafka_yalla_muslim_chpostoperating_incr_explode
  where (dt between '{{start}}' and '{{end}}')
    and app_version='{{app_version}}'
    and device_type in (1, 2)
) t1
group by dt,post_oper_type,device_type,has_session
order by dt asc,post_oper_type asc,device_type asc,has_session asc
