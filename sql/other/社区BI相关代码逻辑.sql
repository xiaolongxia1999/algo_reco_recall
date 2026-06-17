-- 社区相关数据
-- 社区活跃用户数【社区页面访问用户数】 
set hive.vectorized.execution.enabled=false;

with all_reg_user_list as (
select id 
       ,region_tel_code 
       ,device_type
       ,language 
       ,to_date(create_time) as reg_date
from ods_muslim.ods_yalla_muslim__muslim_user_full 
where dt = '${etl_date}'
group by id 
        ,region_tel_code 
        ,device_type
        ,language 
        ,to_date(create_time)
) , page_active_user_list as (
select user_id
        ,app_version
        ,current_page_name
        ,durations as durations
from  dwd_muslim.dwd_muslim_sailfish_biz_buried_page_quit_explode_duration_incr
where dt = '${etl_date}'
and current_page_name in ('ummah', 'postinfo', 'postimage', 'ummah_edit', 'ummah_banner','ummah_lottery', 'ummah_hajj', 'ummahtopic', 'ummahsearch')

union all 

select  user_id
        ,app_version
        ,'ummah_h5' as current_page_name
        ,durations as durations
from  dwd_muslim.dwd_muslim_sailfish_biz_buried_page_quit_explode_duration_incr
where dt = '${etl_date}'
and current_page_name in ('container')
and get_json_object(ext_info,'$.url_address') like '%attribution_source=ummah%'

union all 

select user_id
       ,app_version
       ,'home_ummah_pray' as current_page_name
       ,0 as durations
from (
select cast(prayer as string) as user_id
from ods_muslim.ods_muslim_ummah__ummah_pray_post_full
where dt = to_date(date_add(current_date(),-1))
and to_date(create_time) = '${etl_date}'
) a 
left join (
select user_id as uid,app_version
from dwm_muslim.dwm_muslim_user_group_daily_active_information_incr
where dt = '${etl_date}'
) b 
on user_id = uid
)


select '${etl_date}' as active_date
       ,user_type
       ,data_type
       ,if(language is null or language = 0,1,language) as user_language
       ,app_version
       ,device_type
       ,if(country_name is null,cast(region_tel_code as string),country_name) as country_names
       ,if(register_from is null,'未知',register_from) as register_from
       ,count(distinct user_id) as user_num
       ,sum(durations) as durations
       ,'' as app_channel
from (
select user_id
       ,user_type
       ,data_type
       ,max(app_version) as app_version
       ,sum(durations) as durations
from (
select user_id
       ,'active_user' as user_type
       ,'ummah_all'  as data_type
       ,app_version
       ,durations
from page_active_user_list
where current_page_name in ('ummah', 'postinfo', 'postimage', 'ummah_edit', 'ummah_banner','ummah_lottery', 'ummah_hajj', 'home_ummah_pray', 'ummah_h5', 'ummahtopic', 'ummahsearch')

union all 

select user_id
       ,'new_user' as user_type
       ,'ummah_all'  as data_type
       ,app_version
       ,durations
from page_active_user_list
where current_page_name in ('ummah', 'postinfo', 'postimage', 'ummah_edit', 'ummah_banner','ummah_lottery', 'ummah_hajj', 'home_ummah_pray', 'ummah_h5', 'ummahtopic', 'ummahsearch')
and user_id in (select cast(id as string) from all_reg_user_list where reg_date = '${etl_date}')

union all

select user_id
       ,'active_user' as user_type
       ,current_page_name as data_type
       ,app_version
       ,durations
from page_active_user_list
where current_page_name in ('ummah', 'postinfo', 'postimage', 'ummah_edit', 'ummah_banner','ummah_lottery', 'ummah_hajj')

union all 

select user_id
       ,'new_user' as user_type
       ,current_page_name as data_type
       ,app_version
       ,durations
from page_active_user_list
where current_page_name in ('ummah', 'postinfo', 'postimage', 'ummah_edit', 'ummah_banner','ummah_lottery', 'ummah_hajj')
and user_id in (select cast(id as string) from all_reg_user_list where reg_date = '${etl_date}')
) aa 
group by user_id,user_type,data_type
) a 
left join (
select id 
       ,region_tel_code 
       ,device_type
       ,language 
from all_reg_user_list
) b 
on a.user_id = b.id 
left join (
select country_code 
      ,country_name 
from ods_muslim.ods_import_country_code_full_20230510 
group by country_code 
         ,country_name
) c 
on b.region_tel_code = c.country_code
left join (
select case when f_type = 1 then '分享'
            when f_type = 2 then '自然'
            when f_type = 3 then '广告'
            else '未知'
            end as register_from
       ,user_id as uid
from dwm_muslim.dwm_muslim_user_group_daily_active_information_incr 
where dt = '${etl_date}' 
group by f_type,user_id
) d
on a.user_id = d.uid 
group by user_type
         ,data_type
         ,language
         ,app_version
         ,device_type
         ,country_name
         ,region_tel_code
         ,register_from
;



------- 社区行为部分
-- 发帖用户数、发帖量、人家浏览量
set hive.vectorized.execution.enabled = false;

with all_reg_user_list as (
select id 
       ,to_date(create_time) as reg_date
from ods_muslim.ods_yalla_muslim__muslim_user_full 
where dt = '${etl_date}'
group by id 
        ,to_date(create_time)
) , post_user_list as (
select id as postid 
       ,f_creator_id
       ,case when f_content_type = 0 then '无意义'
             when f_content_type = 1 then '文本帖'  
             when f_content_type = 2 then '图文帖'   
             when f_content_type = 3 then '古兰经'
             when f_content_type = 4 then '视频帖'
             when f_content_type = 5 then '转发帖'
             when f_content_type = 6 then '道具帖'
             else cast(f_content_type as string)
             end as post_type
        ,cast(if(f_poi is null,0,1) as string) as is_region_post
        ,cast(if(f_lottery_url is null,0,1) as string) as is_lottery_post
        ,to_date(create_time) as post_date
FROM dwd_muslim.dwd_muslim_ummah__ummah_post_full
where dt = to_date(date_add(current_date(),-1))
group by id 
         ,f_creator_id
         ,f_content_type
         ,f_poi
         ,f_lottery_url
         ,to_date(create_time) 
), temp_user_list as (
select user_id
      ,post_id
      ,post_oper_type
      ,null per_type 
      ,'' comment_id 
      ,'post' operatesource
from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
where dt = '${etl_date}'
and post_oper_type in (2, 3, 4)  

union all

select prayer as user_id
       ,post_id
       ,5 as post_oper_type   -- 帖子点赞
       ,null per_type 
       ,'' comment_id 
       ,'post' operatesource
from ods_muslim.ods_muslim_ummah__ummah_pray_post_full
where dt = to_date(date_add(current_date(),-1))
and to_date(create_time) = '${etl_date}'

union all 

select prayer as user_id
       ,post_id
       ,null post_oper_type
       ,2 as per_type 
       ,comment_id 
       ,'comment' operatesource
from ods_muslim.ods_muslim_ummah__ummah_pray_comment_full   
where dt = to_date(date_add(current_date(),-1))
and to_date(create_time) = '${etl_date}'

union all

select comment_author as user_id
       ,post_id
       ,null post_oper_type
       ,7 as per_type 
       ,comment_id 
       ,'comment' operatesource
from ods_muslim.ods_muslim_ummah__ummah_comment_full  -- 包含所有评论
where dt = to_date(date_add(current_date(),-1))
and to_date(create_time) = '${etl_date}'

union all 

select f_creator_id as user_id
       ,postid as post_id
       ,1 as post_oper_type
       ,null as per_type
       ,'' as comment_id 
       ,'post' as operatesource
from post_user_list
where post_date = '${etl_date}'
)  , post_active_user_list as (
select user_id
       ,post_oper_type
       ,union_post_id
       ,union_comment_id
       ,num
       ,is_region_post  
       ,is_lottery_post
       ,post_type
       ,'区分帖子类型' as data_type
from(
select user_id
      ,case when post_oper_type = 1 then '发布'
            when post_oper_type = 2 then '曝光'
            when post_oper_type in (3,4) then '浏览详情'
            when post_oper_type = 5 or per_type = 2 then '点赞'
            when per_type in (1,7) then '评论'
            end as post_oper_type
      ,concat(user_id,post_id) as union_post_id
      ,concat(user_id,post_id,nvl(comment_id,'')) as union_comment_id
      ,1 as num
      ,is_region_post  
      ,is_lottery_post
      ,post_type
from(
select user_id
      ,post_id
      ,post_oper_type
      ,per_type 
      ,comment_id 
      ,operatesource
from temp_user_list
) a1
left join (
select postid 
       ,post_type
       ,is_region_post   --是否定位帖  0 非定位帖  1 定位帖
       ,is_lottery_post  -- 是否活动帖  0 非活动帖  1 活动帖
from post_user_list
) a2
on a1.post_id = a2.postid
) b

union all 

select user_id
       ,post_oper_type
       ,union_post_id
       ,union_comment_id
       ,num
       ,'all' as is_region_post  
       ,'all' as is_lottery_post
       ,'all' as post_type
       ,'不区分帖子类型' as data_type
from(
select user_id
      ,case when post_oper_type = 1 then '发布'
            when post_oper_type = 2 then '曝光'
            when post_oper_type in (3,4) then '浏览详情'
            when post_oper_type = 5 or per_type = 2 then '点赞'
            when per_type in (1,7) then '评论'
            end as post_oper_type
      ,concat(user_id,post_id) as union_post_id
      ,concat(user_id,post_id,nvl(comment_id,'')) as union_comment_id
      ,1 as num
from(
select user_id
      ,post_id
      ,post_oper_type
      ,per_type 
      ,comment_id 
      ,operatesource
from temp_user_list
) a
) b
) , ummah_new_user_list as (
select user_id as uid 
from dwm_muslim.dwm_muslim_user_active_module_center_information_full
where dt = to_date(date_add(current_date(),-1))
and first_use_time = '${etl_date}'
and module_type = '社区'
)


select '${etl_date}' as active_date
       ,user_type
       ,if(language is null or language = 0,1,language) as user_language 
       ,app_version
       ,device_type
       ,country_name
       ,if(register_from is null,'未知',register_from) as register_from
       ,post_oper_type as post_op_type
       ,count(distinct user_id) as user_num
       ,sum(post_num) as post_action__num
       ,sum(action__num) as action__num
       ,'' as app_channel
       ,is_region_post  
       ,is_lottery_post
       ,post_type
       ,data_type
from (
select  user_id
        ,'active_user' as user_type
        ,post_oper_type
        ,count(distinct union_post_id) as post_num
        ,sum(num) as action__num
        ,is_region_post  
        ,is_lottery_post
        ,post_type
        ,data_type
from post_active_user_list
group by user_id
        ,post_oper_type
        ,is_region_post  
        ,is_lottery_post
        ,post_type
        ,data_type

union all 

select  user_id
        ,'module_new_user' as user_type
        ,post_oper_type
        ,count(distinct union_post_id) as post_num
        ,sum(num) as action__num
        ,is_region_post  
        ,is_lottery_post
        ,post_type
        ,data_type
from post_active_user_list
where user_id in (select uid from ummah_new_user_list)
group by user_id
        ,post_oper_type
        ,is_region_post  
        ,is_lottery_post
        ,post_type
        ,data_type

union all 

select  user_id
        ,'new_user' as user_type
        ,post_oper_type
        ,count(distinct union_post_id) as post_num
        ,sum(num) as action__num
        ,is_region_post  
        ,is_lottery_post
        ,post_type
        ,data_type
from post_active_user_list
where user_id in (select id from all_reg_user_list where reg_date = '${etl_date}' group by id)
group by user_id
        ,post_oper_type
        ,is_region_post  
        ,is_lottery_post
        ,post_type
        ,data_type
) a 
left join (
select case when f_type = 1 then '分享'
            when f_type = 2 then '自然'
            when f_type = 3 then '广告'
            else '未知'
            end as register_from
       ,user_id as uid
       ,acc_language as language
       ,app_version 
       ,device_type 
       ,country_name 
from dwm_muslim.dwm_muslim_user_group_daily_active_information_incr 
where dt = '${etl_date}' 
group by f_type
        ,user_id
        ,acc_language 
        ,app_version 
        ,device_type 
        ,country_name 
) d
on a.user_id = d.uid 
where post_oper_type is not null
group by user_type 
         ,language
         ,app_version
         ,device_type
         ,country_name
         ,register_from
         ,post_oper_type
         ,is_region_post  
         ,is_lottery_post
         ,post_type
         ,data_type
;

