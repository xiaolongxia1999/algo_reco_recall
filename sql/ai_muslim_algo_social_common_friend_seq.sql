-- 任务: 共同好友数
-- 数据格式:
-- friend_seq: {"58230788":{"score":1.0},"91369489":{"score":1.0},"101911698":{"score":1.0},"123812375":{"score":1.0}}

SET exec_mem_limit = 16G;
SET enable_pipeline_engine = true;

-- INSERT OVERWRITE TABLE ai_muslim.ai_muslim_algo_social_common_friend_seq PARTITION (dt = '{{dt}}')
WITH
-- Step 1: ODS层清洗，并进行无向图“双向打平”
base_edges AS (
    SELECT user_id, other_uid AS friend_id
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
    UNION DISTINCT
    SELECT other_uid AS user_id, user_id AS friend_id
    FROM ods_muslim.ods_muslim_ummah__ummah_friend_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
),

-- Step 2: 二度关系碰撞（G^2 计算）
pair_counts AS (
    SELECT
        e1.user_id AS user_id,
        e2.user_id AS target_user_id,
        COUNT(*) AS common_count
    FROM base_edges e1
    JOIN base_edges e2 ON e1.friend_id = e2.friend_id
    LEFT ANTI JOIN base_edges existing
        ON e1.user_id = existing.user_id
       AND e2.user_id = existing.friend_id
    WHERE e1.user_id != e2.user_id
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
)

-- Step 4: 聚合为 JSON 字符串（Doris 3.x 无 TO_JSON，用 GROUP_CONCAT 拼接）
-- key=目标用户 id，value={"score":共同好友数}
SELECT
    user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT('"', CAST(target_user_id AS STRING), '":{"score":', CAST(CAST(common_count AS DECIMAL(20, 1)) AS STRING), '}'),
            ',' ORDER BY common_count DESC, target_user_id ASC
        ),
        '}'
    ) AS friend_seq,
    '{{dt}}' AS dt
FROM ranked_candidates
WHERE rn <= 10
GROUP BY user_id
