-- 社交推荐-加好友场景召回（单向关注）
-- 前置:
--      ods_muslim.ods_muslim_ummah__ummah_follow_full
--      ods_muslim.ods_muslim_ummah__ummah_friend_full

set hive.auto.convert.join=false;
set hive.execution.engine=spark;
set mapreduce.map.java.opts=-Xmx16384m;
set mapreduce.map.memory.mb=16384;
set mapreduce.reduce.java.opts=-Xmx16384m;
set mapreduce.reduce.memory.mb=16384;

WITH
heavy_follow_user AS (
    SELECT user_id
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
    GROUP BY user_id
    HAVING COUNT(*) >= 200
),
follow_raw AS (
    SELECT f.user_id, f.following_uid, f.follow_time_ms
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full f
    LEFT JOIN heavy_follow_user h ON f.user_id = h.user_id
    WHERE f.is_delete = 0 AND f.dt = '{{dt}}'
      AND f.follow_time_ms > 0
      AND h.user_id IS NULL
),
-- 去掉「对方也关注我」的边，仅保留单向关注
single_follow AS (
    SELECT f.user_id, f.following_uid AS target_uid, f.follow_time_ms
    FROM follow_raw f
    LEFT JOIN follow_raw rev
        ON f.user_id = rev.following_uid
       AND f.following_uid = rev.user_id
    WHERE rev.user_id IS NULL
),
friend_edge AS (
    SELECT user_id AS u, other_uid AS v
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
    UNION
    SELECT other_uid AS u, user_id AS v
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
),
-- 去掉已是好友的
single_not_friend AS (
    SELECT s.user_id, s.target_uid, s.follow_time_ms
    FROM single_follow s
    LEFT JOIN friend_edge fe
        ON s.user_id = fe.u
       AND s.target_uid = fe.v
    WHERE fe.u IS NULL
),
with_elapsed_sec AS (
    SELECT
        user_id,
        target_uid,
        FLOOR((UNIX_TIMESTAMP() * 1000 - CAST(follow_time_ms AS BIGINT)) / 1000) AS follow_elapsed_sec
    FROM single_not_friend
),
ranked AS (
    SELECT
        user_id,
        target_uid,
        follow_elapsed_sec,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY follow_elapsed_sec DESC, target_uid ASC) AS rn
    FROM with_elapsed_sec
),
json_rows AS (
    SELECT user_id, target_uid, follow_elapsed_sec
    FROM ranked
    WHERE rn <= 10
    DISTRIBUTE BY user_id
    SORT BY user_id, follow_elapsed_sec DESC, target_uid ASC
)

INSERT OVERWRITE TABLE ai_muslim.ai_muslim_algo_social_recall_single_follow_seq PARTITION (dt = '{{dt}}')
SELECT
    user_id,
    CONCAT(
        '{',
        CONCAT_WS(
            ',',
            COLLECT_LIST(
                CONCAT(
                    '"', CAST(target_uid AS STRING), '":{"score":',
                    CAST(CAST(follow_elapsed_sec AS DECIMAL(20, 1)) AS STRING), '}'
                )
            )
        ),
        '}'
    ) AS follow_seq,
    '{{dt}}' AS dt
FROM json_rows
GROUP BY user_id
