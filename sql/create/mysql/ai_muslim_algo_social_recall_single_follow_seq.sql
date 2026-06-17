-- MySQL：用户单向关注 Top10（线上当天，无 dt；距今秒数在 follow_seq JSON 内）
-- 库：muslim_recommend
-- 对应任务：sql/ai_muslim_algo_social_single_follow_seq.sql
-- 建议：每日 TRUNCATE + INSERT 或 REPLACE INTO

--CREATE TABLE IF NOT EXISTS muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq
--(
--     user_id     BIGINT       NOT NULL COMMENT '用户id'
--    ,follow_seq  varchar(500)          NOT NULL COMMENT '单向关注序列，json格式，key为目标用户id，value为{"score":单向关注距今秒数（当前时间-follow_time_ms）}'
--    ,update_time DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
--    ,PRIMARY KEY (user_id)
--) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户单向关注推荐Top10（线上当天）';

CREATE TABLE `muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq`
(
    `id`          bigint unsigned NOT NULL AUTO_INCREMENT,
    `user_id`     bigint          NOT NULL COMMENT '用户id',
    `follow_seq`  varchar(500)    NOT NULL COMMENT '单向关注序列，json格式，key为目标用户id，value为{"score":单向关注距今秒数（当前时间-follow_time_ms）}',
    `is_delete`   tinyint(1)      NOT NULL DEFAULT '0' COMMENT '是否删除 0：未删除，1：删除',
    `create_time` datetime(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `update_time` datetime(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后修改时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_user_id` (`user_id`),
    KEY `idx_create_time_` (`create_time`),
    KEY `idx_update_time` (`update_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='用户单向关注推荐Top10（线上当天）'