create table if not exists dwd_muslim.dwd_muslim_ummah_user_click_post_record
(
     dt varchar COMMENT "日期"
    ,user_id varchar COMMENT "用户id"
    ,post_id bigint COMMENT '用户code'

)engine=olap
COMMENT "推荐算法-短剧曝光表"
partition by (`dt`)
