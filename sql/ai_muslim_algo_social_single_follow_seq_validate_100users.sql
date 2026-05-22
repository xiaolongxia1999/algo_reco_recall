-- 快速校验：对 100 个抽样用户跑「单向关注 Top10」逻辑（与 ai_muslim_algo_social_single_follow_seq.sql 一致）
-- 用法：将 {{dt}} 换成实际分区；抽样规则为当日有关注记录且 follow_time_ms>0 的用户，按 user_id 升序取前 100
--
-- 加速：
--   my_follows 仅抽样用户的出边；
--   rev_follows 仅「被关注人 → 抽样用户」方向的边，用于判断是否互关；
--   friend_edge 仅涉及抽样用户的好友记录（再正反打平），用于判断是否好友
--
-- 注意：请勿在本文件前附加「以分号结束的 SET」与下面 WITH 一起提交给 pydoris（会拆成多语句）。
--       需要时请先单独执行 SET，再执行本段。

WITH
sample_users AS (
    SELECT user_id
    FROM (
        SELECT user_id
        FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
        WHERE is_delete = 0 AND dt = '{{dt}}' AND follow_time_ms > 0
        GROUP BY user_id
    ) t
    ORDER BY user_id
    LIMIT 100
),
my_follows AS (
    SELECT f.user_id, f.following_uid, f.follow_time_ms
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full f
    INNER JOIN sample_users s ON f.user_id = s.user_id
    WHERE f.is_delete = 0 AND f.dt = '{{dt}}' AND f.follow_time_ms > 0
),
-- 仅拉「我的关注对象可能回关我」的边，用于互关判断
rev_follows AS (
    SELECT f.user_id, f.following_uid
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full f
    WHERE f.is_delete = 0 AND f.dt = '{{dt}}'
      AND f.user_id IN (SELECT DISTINCT following_uid FROM my_follows)
      AND f.following_uid IN (SELECT user_id FROM sample_users)
),
single_follow AS (
    SELECT m.user_id, m.following_uid AS target_uid, m.follow_time_ms
    FROM my_follows m
    LEFT ANTI JOIN rev_follows rev
        ON m.user_id = rev.following_uid
       AND m.following_uid = rev.user_id
),
friend_edge AS (
    SELECT user_id AS u, other_uid AS v
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
      AND (user_id IN (SELECT user_id FROM sample_users) OR other_uid IN (SELECT user_id FROM sample_users))
    UNION DISTINCT
    SELECT other_uid, user_id
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
      AND (user_id IN (SELECT user_id FROM sample_users) OR other_uid IN (SELECT user_id FROM sample_users))
),
single_not_friend AS (
    SELECT s.user_id, s.target_uid, s.follow_time_ms
    FROM single_follow s
    LEFT ANTI JOIN friend_edge fe
        ON s.user_id = fe.u
       AND s.target_uid = fe.v
),
with_days AS (
    SELECT
        user_id,
        target_uid,
        DATEDIFF(
            STR_TO_DATE('{{dt}}', '%Y-%m-%d'),
            DATE(FROM_UNIXTIME(CAST(follow_time_ms AS BIGINT) / 1000))
        ) AS follow_days
    FROM single_not_friend
),
ranked AS (
    SELECT
        user_id,
        target_uid,
        follow_days,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY follow_days DESC, target_uid ASC) AS rn
    FROM with_days
)

SELECT
    user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT('"', CAST(target_uid AS STRING), '":', CAST(follow_days AS STRING)),
            ',' ORDER BY follow_days DESC, target_uid ASC
        ),
        '}'
    ) AS follow_seq,
    '{{dt}}' AS dt
FROM ranked
WHERE rn <= 10
GROUP BY user_id
ORDER BY user_id
LIMIT 100;
