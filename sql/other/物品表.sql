CREATE TABLE `ods_muslim_ummah__ummah_post_full` ( `id` varchar(1073741824) DEFAULT NULL COMMENT "帖子id",
 `f_creator_id` bigint(20) DEFAULT NULL COMMENT "创建者userId",
 `f_creator_language` bigint(20) DEFAULT NULL COMMENT "用户创建时语言类型枚举值 1.English (英文) 2.Arabic (阿语) 3.Urdu (乌尔都语),4.Hindi (印地语) 5.French (法语) 6.Indonesia(印尼)",
 `f_topic_id` varchar(1073741824) DEFAULT NULL COMMENT "话题id",
 `f_text` varchar(1073741824) DEFAULT NULL COMMENT "文本信息",
 `f_content_type` bigint(20) DEFAULT NULL COMMENT "内容类型",
 `f_position` varchar(1073741824) DEFAULT NULL COMMENT "地理位置： lng,lat",
 `f_pray_count` bigint(20) DEFAULT NULL COMMENT "祈福数量",
 `f_comment_count` bigint(20) DEFAULT NULL COMMENT "评论数量",
 `f_auto_review` tinyint(4) DEFAULT NULL COMMENT "机审核结果 1待审核 2审核通过 3审核不通过",
 `f_admin_review` tinyint(4) DEFAULT NULL COMMENT "人工审结果 1待审核 2审核通过 3审核不通过",
 `f_admin_delete` tinyint(4) DEFAULT NULL COMMENT "后台删除 0否 1是",
 `f_admin_blocked` tinyint(4) DEFAULT NULL COMMENT "是否后台运营屏蔽 0否 1是",
 `f_admin_refined` tinyint(4) DEFAULT NULL COMMENT "后台加精 0否1是",
 `f_post_time_ms` bigint(20) DEFAULT NULL COMMENT "帖子发布时间戳",
 `create_time` datetime DEFAULT NULL COMMENT "创建时间",
 `update_time` datetime DEFAULT NULL COMMENT "最后修改时间",
 `is_delete` tinyint(4) DEFAULT NULL COMMENT "是否删除 0：未删除，1：删除",
 `f_content` varchar(1073741824) DEFAULT NULL COMMENT "帖子除文本外的整体内容结构体，采用pb序列化",
 `f_last_recall_ms` bigint(20) DEFAULT NULL COMMENT "最后可以召回的时间戳",
 `f_lottery_url` varchar(1073741824) DEFAULT NULL COMMENT "抽奖链接地址",
 `f_poi` varchar(1073741824) DEFAULT NULL COMMENT "位置信息",
 `f_favorite_count` bigint(20) DEFAULT NULL COMMENT "收藏数量",
 `f_forward_count` bigint(20) DEFAULT NULL COMMENT "转发数量",
 `f_remark` varchar(1073741824) DEFAULT NULL COMMENT "备注信息,后台使用",
 `f_forwarded_post_id` varchar(1073741824) DEFAULT NULL COMMENT "被转发的帖子,即上一层帖子",
 `f_original_post_id` varchar(1073741824) DEFAULT NULL COMMENT "被转发的原始帖子,即第一条被转发的帖子",
 `f_visible_status` tinyint(4) DEFAULT NULL COMMENT "可见性状态 1都可见 2仅自己可见",
 `dt` varchar(1073741824) DEFAULT NULL )
PARTITION BY (dt) COMMENT ("帖子表") PROPERTIES ("location" = "hdfs://eu-dw-aliyun/user/hive/warehouse/ods_muslim.db/ods_muslim_ummah__ummah_post_full");



--分类统计
select  `类型`, `类别`, cnt
from (
      select case f_creator_language
                 when 1 then "1:英文"
                 when 2 then "2:阿语"
                 when 3 then "3:乌尔都语"
                 when 4 then "4:印地语"
                 when 5 then "5:法语"
                 when 6 then "6:印尼语"
                 else f_creator_language end as `类别`,
             'f_creator_language(发帖语言）'  as `类型`,
             cnt
      from (select f_creator_language, count(distinct id) as cnt
            from ods_muslim.ods_muslim_ummah__ummah_post_full
            where dt = '2025-07-01'
              and is_delete = 0
              and f_admin_delete = 0
            group by f_creator_language
            order by f_creator_language asc) t1

      union all
      select case f_auto_review
                 when 1 then "1:待审核"
                 when 2 then "2:审核通过"
                 when 3 then "3:审核不通过"
                 else f_auto_review end as `类别`,
             'f_auto_review(机审）'      as `类型`,
             cnt
      from (select f_auto_review, count(distinct id) as cnt
            from ods_muslim.ods_muslim_ummah__ummah_post_full
            where dt = '2025-07-01'
              and is_delete = 0
              and f_admin_delete = 0
            group by f_auto_review
            order by f_auto_review asc) t2

      union all
      select case f_admin_review
                 when 1 then "1:待审核"
                 when 2 then "2:审核通过"
                 when 3 then "3:审核不通过"
                 else f_admin_review end as `类别`,
             'f_admin_review(人工审）'    as `类型`,
             cnt
      from (select f_admin_review, count(distinct id) as cnt
            from ods_muslim.ods_muslim_ummah__ummah_post_full
            where dt = '2025-07-01'
              and is_delete = 0
              and f_admin_delete = 0
            group by f_admin_review
            order by f_admin_review asc) t3

      union all
      select case f_admin_blocked
                 when 1 then "1:后台屏蔽-是"
                 when 0 then "0:后台屏蔽-否"
                 else f_admin_blocked end as `类别`,
             'f_admin_blocked(后台屏蔽）'  as `类型`,
             cnt
      from (select f_admin_blocked, count(distinct id) as cnt
            from ods_muslim.ods_muslim_ummah__ummah_post_full
            where dt = '2025-07-01'
              and is_delete = 0
              and f_admin_delete = 0
            group by f_admin_blocked
            order by f_admin_blocked asc) t4

      union all
      select case f_admin_refined
                 when 1 then "1:后台加精-是"
                 when 0 then "0:后台加精-否"
                 else f_admin_refined end as `类别`,
             'f_admin_refined(运营加精）'  as `类型`,
             cnt
      from (select f_admin_refined, count(distinct id) as cnt
            from ods_muslim.ods_muslim_ummah__ummah_post_full
            where dt = '2025-07-01'
              and is_delete = 0
              and f_admin_delete = 0
            group by f_admin_refined
            order by f_admin_refined asc) t5

      union all
      select case f_visible_status
                 when 1 then "1:都可见"
                 when 2 then "2:仅自己可见"
                 else f_visible_status end  as `类别`,
             'f_visible_status(可见性状态）' as `类型`,
             cnt
      from (select f_visible_status, count(distinct id) as cnt
            from ods_muslim.ods_muslim_ummah__ummah_post_full
            where dt = '2025-07-01'
              and is_delete = 0
              and f_admin_delete = 0
            group by f_visible_status
            order by f_visible_status asc) t6
) t
order by `类型`, cnt desc

--连续特征（点赞数等的分布)