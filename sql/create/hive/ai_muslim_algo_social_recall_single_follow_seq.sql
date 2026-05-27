-- Hive：用户单向关注 Top10（按 dt 分区；距今秒数在 follow_seq JSON 内）
-- 库：ai_muslim
-- 对应任务：sql/select/hive/ai_muslim_algo_social_recall_single_follow_seq.sql

CREATE TABLE IF NOT EXISTS ai_muslim.ai_muslim_algo_social_recall_single_follow_seq (
     user_id     BIGINT  COMMENT '用户id'
    ,follow_seq  STRING  COMMENT '单向关注序列，json格式，key为目标用户id，value为{"score":单向关注距今秒数（当前时间-follow_time_ms）}'
)
COMMENT '用户单向关注推荐Top10'
PARTITIONED BY (dt STRING COMMENT '分区日期，yyyy-MM-dd')
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
