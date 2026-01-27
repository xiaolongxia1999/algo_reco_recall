--create table ai_muslim.ai_muslim_algo_rec_recall_post_list (
--     user_id string COMMENT '用户id'
--    ,post_list string COMMENT '召回结果列表,json格式,召回内容id:召回分'
--    ,recall_partition string COMMENT '召回分区'
--    ,create_time string COMMENT '创建时间'
--    ,update_time string COMMENT '更新时间'
--) COMMENT 'muslim社区离线召回结果表' PARTITIONED BY (`dt` string COMMENT '分区日期' ) stored as orc  tblproperties ("orc.compress"="snappy");


CREATE TABLE IF NOT EXISTS ai_muslim.ai_muslim_algo_rec_recall_post_list_txt (
     user_id string COMMENT '用户id'
    ,post_list string COMMENT '召回结果列表,json格式,召回内容id:召回分'
    ,recall_partition string COMMENT '召回分区'
    ,create_time string COMMENT '创建时间'
    ,update_time string COMMENT '更新时间'
) COMMENT 'muslim社区离线召回结果表(txt格式)'
PARTITIONED BY (`dt` string COMMENT '分区日期' )
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;