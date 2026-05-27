-- Doris：用户单向关注 Top10（按 dt 分区，保留近 7 天便于分析；距今秒数在 follow_seq JSON 内）
-- 库：ai_muslim
-- 对应任务：sql/select/doris/ai_muslim_algo_social_recall_single_follow_seq.sql

CREATE TABLE IF NOT EXISTS ai_muslim.ai_muslim_algo_social_recall_single_follow_seq
(
     dt          VARCHAR(32)   COMMENT '分区日期，yyyy-MM-dd'
    ,user_id     BIGINT        COMMENT '用户id'
    ,follow_seq  VARCHAR(4096) COMMENT '单向关注序列，json格式，key为目标用户id，value为{"score":单向关注距今秒数（当前时间-follow_time_ms）}'
)
ENGINE=OLAP
DUPLICATE KEY(dt, user_id)
COMMENT '用户单向关注推荐Top10'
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
