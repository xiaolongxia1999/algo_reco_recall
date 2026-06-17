-- Mock：向 muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq 写入 mock 数据
-- 目标表结构：sql/create/mysql/ai_muslim_algo_social_recall_single_follow_seq.sql
-- 源表：muslim_recommend.social_user_feature（依赖字段 user_id）
--
-- 逻辑：对每个 user_id 伪随机选 10 个其他用户，组装 follow_seq JSON：
--       {"104137731":{"score":23403413.0},"27672637":{"score":8638975.0},...}
--       score = 单向关注距今秒数，mock 为 [1,100] 天内随机一天 * 86400
--
-- 【推荐】请用 Python 脚本写入（配置见 sql/mock/mysql/conf.yaml）：
--   python script/mock_social_recall_seq.py --table single_follow
--   python script/mock_social_recall_seq.py --table all
--
-- 下方为纯 SQL 备用方案（MySQL 8+，17 万用户通常较慢，不推荐）
-- 注意：follow_seq 字段 varchar(500)，user_id 位数过长时 Top10 可能超长

-- TRUNCATE TABLE muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq;

REPLACE INTO muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq
    (user_id, follow_seq)
WITH
user_index AS (
    SELECT
        user_id,
        ROW_NUMBER() OVER (ORDER BY user_id) - 1 AS idx,
        COUNT(*) OVER () AS total_cnt
    FROM muslim_recommend.social_user_feature
    WHERE user_id IS NOT NULL
),
slots AS (
    SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL
    SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL
    SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12
),
pair_candidates AS (
    SELECT
        u.user_id,
        s.k,
        MOD(
            u.idx
            + s.k * 15937
            + MOD(CRC32(CONCAT(CAST(u.user_id AS CHAR), '_', s.k)), 8191),
            u.total_cnt
        ) AS target_idx
    FROM user_index u
    CROSS JOIN slots s
),
pairs AS (
    SELECT
        c.user_id,
        c.k,
        tgt.user_id AS target_user_id,
        CAST(
            (MOD(CRC32(CONCAT(CAST(c.user_id AS CHAR), '_days_', CAST(tgt.user_id AS CHAR))), 100) + 1)
            * 86400
            AS DECIMAL(20, 1)
        ) AS score,
        ROW_NUMBER() OVER (
            PARTITION BY c.user_id, tgt.user_id
            ORDER BY c.k
        ) AS target_dup_rn
    FROM pair_candidates c
    INNER JOIN user_index tgt ON tgt.idx = c.target_idx
    WHERE tgt.user_id <> c.user_id
),
top10 AS (
    SELECT
        user_id,
        target_user_id,
        score
    FROM (
        SELECT
            user_id,
            target_user_id,
            score,
            ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY k) AS rn
        FROM pairs
        WHERE target_dup_rn = 1
    ) ranked
    WHERE rn <= 10
)
SELECT
    user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT(
                '"', target_user_id, '":{"score":',
                CAST(score AS CHAR),
                '}'
            )
            ORDER BY score DESC, target_user_id ASC
            SEPARATOR ','
        ),
        '}'
    ) AS follow_seq
FROM top10
GROUP BY user_id;
