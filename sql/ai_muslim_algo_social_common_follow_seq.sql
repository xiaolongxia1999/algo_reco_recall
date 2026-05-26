-- 任务: 为每个用户计算 10 个有过共同关注的其他用户序列
-- 数据格式：
-- common_follow_seq：{"62334234":{"score":1.0,"uid":37957213},"70307197":{"score":1.0,"uid":37957213},"77854284":{"score":1.0,"uid":37957213},"87620864":{"score":1.0,"uid":37957213},"93164768":{"score":1.0,"uid":37957213}}

SET exec_mem_limit = 16G;
SET enable_pipeline_engine = true;

-- INSERT OVERWRITE TABLE ai_muslim.ai_muslim_algo_social_common_follow_seq PARTITION (dt = '{{dt}}')
WITH
-- Step 1: 清洗关注边（有向：粉丝 -> 被关注人）
base_edges AS (
    SELECT user_id, following_uid
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
),

-- Step 2: 通过共同被关注人碰撞，统计共同关注数，并保留一个示例共同关注 id
pair_counts AS (
    SELECT
        e1.user_id AS user_id,
        e2.user_id AS target_user_id,
        COUNT(*) AS common_count,
        MIN(e1.following_uid) AS common_following_uid
    FROM base_edges e1
    JOIN base_edges e2 ON e1.following_uid = e2.following_uid
    WHERE e1.user_id != e2.user_id
    GROUP BY e1.user_id, e2.user_id
),

-- Step 3: 每个用户按共同关注数取 Top10
ranked_candidates AS (
    SELECT
        user_id,
        target_user_id,
        common_count,
        common_following_uid,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY common_count DESC, target_user_id ASC) AS rn
    FROM pair_counts
)

-- Step 4: 聚合为 JSON 字符串（Doris 3.x 无 TO_JSON，用 GROUP_CONCAT 拼接）
-- key=目标用户 id，value={"score":共同关注数,"uid":示例共同关注用户id}
SELECT
    user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT(
                '"', CAST(target_user_id AS STRING), '":{"score":', CAST(CAST(common_count AS DECIMAL(20, 1)) AS STRING),
                ',"uid":', CAST(common_following_uid AS STRING), '}'
            ),
            ',' ORDER BY common_count DESC, target_user_id ASC
        ),
        '}'
    ) AS common_follow_seq,
    '{{dt}}' AS dt
FROM ranked_candidates
WHERE rn <= 10
GROUP BY user_id
