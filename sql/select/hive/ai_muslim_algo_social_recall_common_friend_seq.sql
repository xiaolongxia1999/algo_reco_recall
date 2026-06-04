-- 任务: 共同好友数
-- 总量: 396425
-- 数据格式:
-- friend_seq: {"58230788":{"score":1.0},"91369489":{"score":1.0},...}
-- 过滤：
--   1) 好友列表条数 >= 200 的用户不参与计算（出度）
--   2) 被加好友数（碰撞枢纽 friend_id 度数）>= 500 不参与碰撞（入度，避免大号 O(k²) 笛卡尔爆炸）
-- 引擎: Hive（与 sql/select/doris 同名文件逻辑一致）
-- 调参: eligible_friend_pivot 中 pivot_cnt < 500 可按数据分布调整

-- INSERT OVERWRITE TABLE ai_muslim.ai_muslim_algo_social_recall_common_friend_seq PARTITION (dt = '{{dt}}')
WITH
daily_friend AS (
    SELECT user_id, other_uid AS friend_id
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
),
heavy_friend_user AS (
    SELECT user_id
    FROM daily_friend
    GROUP BY user_id
    HAVING COUNT(*) >= 200
),
-- Step 1: ODS层清洗，并进行无向图“双向打平”
friend_rows AS (
    SELECT user_id, friend_id
    FROM daily_friend
    UNION DISTINCT
    SELECT friend_id AS user_id, user_id AS friend_id
    FROM daily_friend
),
eligible_friend_pivot AS (
    SELECT friend_id
    FROM friend_rows
    GROUP BY friend_id
    HAVING COUNT(*) >= 2 AND COUNT(*) < 500
),
base_edges AS (
    SELECT fr.user_id, fr.friend_id
    FROM friend_rows fr
    INNER JOIN eligible_friend_pivot ep ON fr.friend_id = ep.friend_id
    LEFT JOIN heavy_friend_user hu ON fr.user_id = hu.user_id
    WHERE hu.user_id IS NULL
),
-- Step 2: 二度关系碰撞（G^2 计算）
pair_counts AS (
    SELECT
        e1.user_id AS user_id,
        e2.user_id AS target_user_id,
        COUNT(*) AS common_count
    FROM base_edges e1
    JOIN base_edges e2 ON e1.friend_id = e2.friend_id
    LEFT JOIN base_edges existing
        ON e1.user_id = existing.user_id
       AND e2.user_id = existing.friend_id
    WHERE e1.user_id != e2.user_id
      AND existing.user_id IS NULL
    GROUP BY e1.user_id, e2.user_id
),
-- Step 3: 每个用户按共同好友数取 Top10
ranked_candidates AS (
    SELECT
        user_id,
        target_user_id,
        common_count,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY common_count DESC, target_user_id ASC) AS rn
    FROM pair_counts
),
-- Step 4: 聚合为 JSON 字符串
json_rows AS (
    SELECT user_id, target_user_id, common_count
    FROM ranked_candidates
    WHERE rn <= 10
    DISTRIBUTE BY user_id
    SORT BY user_id, common_count DESC, target_user_id ASC
)
SELECT
    user_id,
    CONCAT(
        '{',
        CONCAT_WS(
            ',',
            COLLECT_LIST(
                CONCAT(
                    '"', CAST(target_user_id AS STRING), '":{"score":',
                    CAST(CAST(common_count AS DECIMAL(20, 1)) AS STRING), '}'
                )
            )
        ),
        '}'
    ) AS friend_seq,
    '{{dt}}' AS dt
FROM json_rows
GROUP BY user_id
