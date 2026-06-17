
--社区<分语区>日活用户

--    select post_author_language as `帖子发布语言`, count_post as `帖子数`
--    from (
--        select case post_author_language when 1 then '英语'
--                         when 2 then '阿语'
--                         when 3 then '乌尔都语'
--                         when 4 then '印地语'
--                         when 5 then '法语'
--                         when 6 then '印度尼西亚语' else '其他' end as post_author_language,
--            count(distinct post_id) as count_post
--        from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
--        where dt='{{dt}}'
--            and post_oper_type=2
--        group by post_author_language
--    ) t1



--用户<分注册语区、最新语区>活跃分布
with daily_user as (
    select user_id, language, last_language
    from (
        select distinct user_id
        from ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
        where dt='{{dt}}'
            and post_oper_type=2
    ) t1
    left join (
        select id, language, last_language
        from ods_muslim.ods_yalla_muslim__muslim_user_full
        where dt='{{dt}}'
    ) t2
    on t1.user_id=t2.id
)



select case language when 1 then '英语'
                     when 2 then '阿语'
                     when 3 then '乌尔都语'
                     when 4 then '印地语'
                     when 5 then '法语'
                     when 6 then '印度尼西亚语' else '其他' end as `语区` --1：英语，2：阿语，3：乌尔都语，4：印地语，5：法语，6：印度尼西亚语)
    , `用户数`, `语言类型`
from (
    select language, count(distinct user_id) as `用户数`, '注册语言' as `语言类型`
    from daily_user
    group by language

    union

    select last_language as language, count(distinct user_id) as `用户数`, '最新语言' as `语言类型`
    from daily_user
    group by last_language
) t3
order by `语言类型` asc ,`用户数` desc



