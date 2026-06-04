-- MySQL：用户单向关注 Top10（线上当天，无 dt；距今秒数在 follow_seq JSON 内）
-- 库：muslim_recommend
-- 对应任务：sql/ai_muslim_algo_social_single_follow_seq.sql
-- 建议：每日 TRUNCATE + INSERT 或 REPLACE INTO

CREATE TABLE IF NOT EXISTS muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq
(
     user_id     BIGINT       NOT NULL COMMENT '用户id'
    ,follow_seq  varchar(500)          NOT NULL COMMENT '单向关注序列，json格式，key为目标用户id，value为{"score":单向关注距今秒数（当前时间-follow_time_ms）}'
    ,update_time DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
    ,PRIMARY KEY (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户单向关注推荐Top10（线上当天）';
