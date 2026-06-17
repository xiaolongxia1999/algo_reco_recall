
select `类型`, `类别`, cnt
from (
      select case user_type when 1 then "1:游客" else "其他" end as `类别`, 'user_type(用户类型）' as `类型`, cnt
      from (select user_type, count(distinct id) as cnt
            from ods_muslim.ods_yalla_muslim__muslim_user_full
            where dt = '2025-07-01'
              and is_delete = 0
            group by user_type
            order by user_type asc) t1

      union all

      select case device_type when 1 then "1:android" when 2 then "2:ios" else "其他" end as `类别`,
             'device_type(设备类型)'                                                      as `类型`,
             cnt
      from (select device_type, count(distinct id) as cnt
            from ods_muslim.ods_yalla_muslim__muslim_user_full
            where dt = '2025-07-01'
              and is_delete = 0
            group by device_type
            order by device_type asc) t2

      union all

      select case language when 1 then "1:英语" when 2 then "2:阿语" else language end as `类别`, 'language(语言)' as `类型`, cnt
      from
          (select language, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by language order by language asc
          ) t3

      union all

      select os_version as `类别`, 'os_version（系统版本）' as `类型`, cnt
      from
          (select os_version, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by os_version order by os_version asc
          ) t4

      union all

      select app_version as `类别`, 'app_version（app版本）' as `类型`, cnt
      from
          (select app_version, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by app_version order by app_version asc
          ) t5

      union all
      select case register_reason when 0 then "0:首次安装" when 1 then "1:退出登录后安装" when 2 then "2: 删除账号后安装" else "其他" end as `类别`, 'register_reason(登录原因)' as `类型`, cnt
      from
          (select register_reason, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by register_reason order by register_reason asc
          ) t6

      union all
      select app_channel as `类别`, 'app_channel（下载渠道）' as `类型`, cnt
      from
          (select app_channel, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by app_channel order by app_channel asc
          ) t7

      union all

      select case user_name_source when 0 then "0：未知" when 1 then "1:用户手动设置" when 2 then "2:官方重置" when 3 then "3:email登录" when 4 then "Facebook登录" when 5 then "apple登录" else "其他" end as `类别`, 'user_name_source(用户来源)' as `类型`, cnt
      from
          (select user_name_source, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by user_name_source order by user_name_source asc
          ) t8

      union all

      select case gender when 0 then "0：未指定" when 1 then "1:男性" when 2 then "2:女性" else "其他" end as `类别`, 'gender(性别)' as `类型`, cnt
      from
          (select gender, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by gender order by gender asc
          ) t9

      union all
      select country_code as `类别`, 'country_code（国家编码）' as `类型`, cnt
      from
          (select country_code, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by country_code order by country_code asc
          ) t10

      union all

      select case membership_type when 1 then "1:基础会员" when 2 then "2:高级会员" when 99 then "99:非会员" else "其他" end as `类别`, 'membership_type(会员数)' as `类型`, cnt
      from
          (select membership_type, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by membership_type order by membership_type asc
          ) t11

      union all

      select case last_language when 1 then "1:英语" when 2 then "2:阿语" when 3 then "3:乌尔都语" when 4 then "4:印地语" when 5 then "5:法语" when 6 then "印度尼西亚语" else "其他" end as `类别`, 'last_language(最新语言)' as `类型`, cnt
      from
          (select last_language, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by last_language order by last_language asc
          ) t12

      union all

      select case app_id when 1 then "1:wemuslim" when 2 then "2:lite" else "其他" end as `类别`, 'app_id' as `类型`, cnt
      from
          (select app_id, count (distinct id) as cnt from ods_muslim.ods_yalla_muslim__muslim_user_full where dt='2025-07-01' and is_delete=0 group by app_id order by app_id asc
          ) t13
) t
order by `类型`, cnt desc