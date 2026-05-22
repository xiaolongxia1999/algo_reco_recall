-- 任务：用户对「单向关注」对象的 Top10（排除互关、排除好友）
-- 过滤：
--   a. 被对方关注：若 B 也关注 A，则 A→B 不算单向关注，丢弃
--   b. 好友：若 A、B 在好友表有一条边（任一侧），则丢弃
-- 输出：user_id, follow_seq（json：目标用户id -> {"score":单向关注距今秒数}）, dt
-- 示例 follow_seq：{"32242424":{"score":2592000},"17348":{"score":1036800}}

SET exec_mem_limit = 16G;
SET enable_pipeline_engine = true;

-- INSERT OVERWRITE TABLE ai_muslim.ai_muslim_algo_social_single_follow_seq PARTITION (dt = '{{dt}}')
WITH
follow_raw AS (
    SELECT user_id, following_uid, follow_time_ms
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
      AND follow_time_ms > 0
),
-- 去掉「对方也关注我」的边，仅保留单向关注
single_follow AS (
    SELECT f.user_id, f.following_uid AS target_uid, f.follow_time_ms
    FROM follow_raw f
    LEFT ANTI JOIN follow_raw rev
        ON f.user_id = rev.following_uid
       AND f.following_uid = rev.user_id
),
friend_edge AS (
    SELECT user_id AS u, other_uid AS v
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
    UNION DISTINCT
    SELECT other_uid, user_id
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
),
-- 去掉已是好友的
single_not_friend AS (
    SELECT s.user_id, s.target_uid, s.follow_time_ms
    FROM single_follow s
    LEFT ANTI JOIN friend_edge fe
        ON s.user_id = fe.u
       AND s.target_uid = fe.v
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
)

SELECT
    user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT('"', CAST(target_uid AS STRING), '":{"score":', CAST(follow_elapsed_sec AS STRING), '}'),
            ',' ORDER BY follow_elapsed_sec DESC, target_uid ASC
        ),
        '}'
    ) AS follow_seq,
    '{{dt}}' AS dt
FROM ranked
WHERE rn <= 10
GROUP BY user_id
