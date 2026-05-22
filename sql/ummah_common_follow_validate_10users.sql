-- 快速校验：仅对 10 个抽样用户跑「共同关注序列」逻辑（与 ummah_common_follow.sql 一致）
-- 用法：把 {{dt}} 换成实际分区日期后执行
-- 抽样：当日有关注行为的 user_id 升序取前 10
--
-- 说明：单条 SELECT，避免 pydoris 多语句拆分后 WITH 被截断导致语法错误
-- 可选：执行前单独跑 SET exec_mem_limit / enable_pipeline_engine

SELECT
    user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT('"', CAST(target_user_id AS STRING), '":', CAST(common_following_uid AS STRING)),
            ',' ORDER BY target_user_id
        ),
        '}'
    ) AS common_follow_seq,
    '{{dt}}' AS dt
FROM (
    SELECT
        user_id,
        target_user_id,
        common_following_uid,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY target_user_id) AS rn
    FROM (
        SELECT
            e1.user_id AS user_id,
            e2.user_id AS target_user_id,
            MIN(e1.following_uid) AS common_following_uid
        FROM (
            SELECT f.user_id, f.following_uid
            FROM ods_muslim.ods_muslim_ummah__ummah_follow_full f
            INNER JOIN (
                SELECT user_id
                FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
                WHERE is_delete = 0 AND dt = '{{dt}}'
                GROUP BY user_id
                ORDER BY user_id
                LIMIT 10
            ) sample_users ON f.user_id = sample_users.user_id
            WHERE f.is_delete = 0 AND f.dt = '{{dt}}'
        ) e1
        INNER JOIN (
            SELECT f.user_id, f.following_uid
            FROM ods_muslim.ods_muslim_ummah__ummah_follow_full f
            WHERE f.is_delete = 0
              AND f.dt = '{{dt}}'
              AND f.following_uid IN (
                  SELECT me.following_uid
                  FROM ods_muslim.ods_muslim_ummah__ummah_follow_full me
                  INNER JOIN (
                      SELECT user_id
                      FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
                      WHERE is_delete = 0 AND dt = '{{dt}}'
                      GROUP BY user_id
                      ORDER BY user_id
                      LIMIT 10
                  ) su ON me.user_id = su.user_id
                  WHERE me.is_delete = 0 AND me.dt = '{{dt}}'
              )
        ) e2 ON e1.following_uid = e2.following_uid
        WHERE e1.user_id != e2.user_id
        GROUP BY e1.user_id, e2.user_id
    ) pair_examples
) ranked_candidates
WHERE rn <= 10
GROUP BY user_id
ORDER BY user_id
