-- MySQL：用户共同好友推荐 Top10（线上查询，仅保留当天，无 dt 字段）
-- 库：muslim_recommend
-- 对应任务：sql/ummah_common_friends.sql
-- 建议：每日全量 REPLACE INTO / TRUNCATE + INSERT

--CREATE TABLE IF NOT EXISTS muslim_recommend.ai_muslim_algo_social_recall_common_friend_seq
--(
--     user_id     BIGINT       NOT NULL COMMENT '用户id'
--    ,friend_seq  varchar(500)          NOT NULL COMMENT '有过共同好友的用户序列，json格式，key为目标用户id，value为{"score":共同好友数}'
--    ,update_time DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
--    ,PRIMARY KEY (user_id)
--) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户共同好友推荐Top10（线上当天）';

CREATE TABLE `muslim_recommend.ai_muslim_algo_social_recall_common_friend_seq`
(
    `id`          bigint unsigned NOT NULL AUTO_INCREMENT,
    `user_id`     bigint          NOT NULL COMMENT '用户id',
    `friend_seq`  varchar(500)    NOT NULL COMMENT '有过共同好友的用户序列，json格式，key为目标用户id，value为{"score":共同好友数}',
    `is_delete`   tinyint(1)      NOT NULL DEFAULT '0' COMMENT '是否删除 0：未删除，1：删除',
    `create_time` datetime(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `update_time` datetime(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后修改时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_user_id` (`user_id`),
    KEY `idx_create_time_` (`create_time`),
    KEY `idx_update_time` (`update_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='用户共同好友推荐Top10（线上当天）'