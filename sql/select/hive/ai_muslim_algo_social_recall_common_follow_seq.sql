-- 任务: 为每个用户计算 10 个有过共同关注的其他用户序列
-- 总量: 647398
-- 数据格式：
-- common_follow_seq：{"62334234":{"score":1.0,"uid":37957213},...}
-- 过滤：
--   1) 关注列表条数 >= 200 的用户不参与计算（出度）
--   2) 被关注人粉丝数 >= 500 不参与碰撞（入度，避免大号 O(k²) 笛卡尔爆炸）
--   3) 碰撞阶段 user_id < target_user_id 去重后再展开，join 中间量约减半
-- 引擎: Hive（与 sql/select/doris 同名文件逻辑一致；JSON 聚合用 COLLECT_LIST + CONCAT_WS）
-- 调参: eligible_followee 中 fan_cnt < 500 可按数据分布调整


-- INSERT OVERWRITE TABLE ai_muslim.ai_muslim_algo_social_recall_common_follow_seq PARTITION (dt = '{{dt}}')
WITH
daily_follow AS (
    SELECT user_id, following_uid
    FROM ods_muslim.ods_muslim_ummah__ummah_follow_full
    WHERE is_delete = 0 AND dt = '{{dt}}'
),
heavy_follow_user AS (
    SELECT user_id
    FROM daily_follow
    GROUP BY user_id
    HAVING COUNT(*) >= 200
),
eligible_followee AS (
    SELECT following_uid
    FROM daily_follow
    GROUP BY following_uid
    HAVING COUNT(*) >= 2 AND COUNT(*) < 500
),
-- Step 1: 清洗关注边（有向：粉丝 -> 被关注人），仅保留可碰撞的被关注人
base_edges AS (
    SELECT d.user_id, d.following_uid
    FROM daily_follow d
    INNER JOIN eligible_followee ef ON d.following_uid = ef.following_uid
    LEFT JOIN heavy_follow_user h ON d.user_id = h.user_id
    WHERE h.user_id IS NULL
),
-- Step 2: 共同被关注人碰撞（对称去重后展开）
pair_half AS (
    SELECT
        e1.user_id AS user_id,
        e2.user_id AS target_user_id,
        COUNT(*) AS common_count,
        MIN(e1.following_uid) AS common_following_uid
    FROM base_edges e1
    INNER JOIN base_edges e2
        ON e1.following_uid = e2.following_uid
    WHERE e1.user_id < e2.user_id
    GROUP BY e1.user_id, e2.user_id
),
pair_counts AS (
    SELECT user_id, target_user_id, common_count, common_following_uid
    FROM pair_half
    UNION ALL
    SELECT target_user_id AS user_id, user_id AS target_user_id, common_count, common_following_uid
    FROM pair_half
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
),
-- Step 4: 聚合为 JSON 字符串
json_rows AS (
    SELECT user_id, target_user_id, common_count, common_following_uid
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
                    CAST(CAST(common_count AS DECIMAL(20, 1)) AS STRING),
                    ',"uid":', CAST(common_following_uid AS STRING), '}'
                )
            )
        ),
        '}'
    ) AS common_follow_seq,
    '{{dt}}' AS dt
FROM json_rows
GROUP BY user_id
