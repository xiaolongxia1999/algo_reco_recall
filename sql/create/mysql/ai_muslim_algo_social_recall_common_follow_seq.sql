-- MySQL：用户共同关注推荐 Top10（线上查询，仅保留当天，无 dt 字段）
-- 库：muslim_recommend
-- 对应任务：sql/ummah_common_follow.sql
-- 建议：每日全量 REPLACE INTO / TRUNCATE + INSERT

CREATE TABLE IF NOT EXISTS muslim_recommend.ai_muslim_algo_social_recall_common_follow_seq
(
     user_id             BIGINT       NOT NULL COMMENT '用户id'
    ,common_follow_seq   varchar(500)         NOT NULL COMMENT '有过共同关注的用户序列，json格式，key为目标用户id，value为{"score":共同关注数,"uid":示例共同关注用户id}'
    ,update_time         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
    ,PRIMARY KEY (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户共同关注推荐Top10（线上当天）';