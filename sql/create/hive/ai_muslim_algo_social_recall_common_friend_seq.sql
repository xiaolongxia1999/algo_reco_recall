-- Hive：用户共同好友推荐 Top10（按 dt 分区）
-- 库：ai_muslim
-- 对应任务：sql/select/hive/ai_muslim_algo_social_recall_common_friend_seq.sql

CREATE TABLE IF NOT EXISTS ai_muslim.ai_muslim_algo_social_recall_common_friend_seq (
     user_id     BIGINT  COMMENT '用户id'
    ,friend_seq  STRING  COMMENT '有过共同好友的用户序列，json格式，key为目标用户id，value为{"score":共同好友数}'
)
COMMENT '用户共同好友推荐Top10'
PARTITIONED BY (dt STRING COMMENT '分区日期，yyyy-MM-dd')
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
