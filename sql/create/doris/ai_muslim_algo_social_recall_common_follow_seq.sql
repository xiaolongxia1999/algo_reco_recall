-- Doris：用户共同关注推荐 Top10（按 dt 分区，保留近 7 天便于分析）
-- 库：ai_muslim
-- 对应任务：sql/select/doris/ai_muslim_algo_social_recall_common_follow_seq.sql

CREATE TABLE IF NOT EXISTS ai_muslim.ai_muslim_algo_social_recall_common_follow_seq
(
     dt                  VARCHAR(32)  COMMENT '分区日期，yyyy-MM-dd'
    ,user_id             BIGINT       COMMENT '用户id'
    ,common_follow_seq   VARCHAR(4096) COMMENT '有过共同关注的用户序列，json格式，key为目标用户id，value为{"score":共同关注数,"uid":示例共同关注用户id}'
)
ENGINE=OLAP
DUPLICATE KEY(dt, user_id)
COMMENT '社交场景召回：用户共同关注推荐Top10'
PARTITION BY RANGE(dt)()
DISTRIBUTED BY HASH(user_id) BUCKETS 16
PROPERTIES (
    "replication_num" = "3",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "1",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "16",
    "dynamic_partition.create_history_partition" = "true"
);
