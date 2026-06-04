-- MySQL：用户共同好友推荐 Top10（线上查询，仅保留当天，无 dt 字段）
-- 库：muslim_recommend
-- 对应任务：sql/ummah_common_friends.sql
-- 建议：每日全量 REPLACE INTO / TRUNCATE + INSERT

CREATE TABLE IF NOT EXISTS muslim_recommend.ai_muslim_algo_social_recall_common_friend_seq
(
     user_id     BIGINT       NOT NULL COMMENT '用户id'
    ,friend_seq  varchar(500)          NOT NULL COMMENT '有过共同好友的用户序列，json格式，key为目标用户id，value为{"score":共同好友数}'
    ,update_time DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
    ,PRIMARY KEY (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户共同好友推荐Top10（线上当天）';
