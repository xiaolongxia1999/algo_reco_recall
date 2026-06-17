-- Mock：向 muslim_recommend.ai_muslim_algo_social_recall_common_follow_seq 写入 mock 数据
-- 目标表结构：sql/create/mysql/ai_muslim_algo_social_recall_common_follow_seq.sql
-- 源表：muslim_recommend.social_user_feature（依赖字段 user_id）
--
-- 逻辑：对每个 user_id 伪随机选 10 个其他用户，组装 common_follow_seq JSON：
--       {"62334234":{"score":1.0,"uid":37957213},...}
--
-- 【推荐】请用 Python 脚本写入（配置见 sql/mock/mysql/conf.yaml）：
--   python script/mock_social_recall_seq.py --table common_follow
--   python script/mock_social_recall_seq.py --table all
--
-- 下方为纯 SQL 备用方案（MySQL 8+，通常需数十秒～数分钟）：
--   物化 MEMORY 临时表 + 纯整数 MOD 取目标，约 17 万 × 10 行 join
--
-- 注意：common_follow_seq varchar(500)，user_id 位数过长时 Top10 可能超长

-- TRUNCATE TABLE muslim_recommend.ai_muslim_algo_social_recall_common_follow_seq;

DROP TEMPORARY TABLE IF EXISTS tmp_mock_user_idx;
CREATE TEMPORARY TABLE tmp_mock_user_idx (
    idx     INT UNSIGNED NOT NULL,
    user_id BIGINT       NOT NULL,
    n       INT UNSIGNED NOT NULL,
    PRIMARY KEY (idx),
    KEY idx_user_id (user_id)
) ENGINE = MEMORY;

INSERT INTO tmp_mock_user_idx (idx, user_id, n)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY user_id) - 1 AS UNSIGNED) AS idx,
    user_id,
    CAST(COUNT(*) OVER () AS UNSIGNED) AS n
FROM muslim_recommend.social_user_feature
WHERE user_id IS NOT NULL;

SET SESSION unique_checks = 0;
SET SESSION foreign_key_checks = 0;

INSERT INTO muslim_recommend.ai_muslim_algo_social_recall_common_follow_seq
    (user_id, common_follow_seq)
SELECT
    u.user_id,
    CONCAT(
        '{',
        GROUP_CONCAT(
            CONCAT(
                '"', t.user_id, '":{"score":1.0,"uid":', uid_u.user_id, '}'
            )
            ORDER BY t.user_id
            SEPARATOR ','
        ),
        '}'
    ) AS common_follow_seq
FROM tmp_mock_user_idx u
CROSS JOIN (
    SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL
    SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL
    SELECT 9 UNION ALL SELECT 10
) s
INNER JOIN tmp_mock_user_idx t
    ON t.idx = MOD(u.idx + s.k * 15937, u.n)
INNER JOIN tmp_mock_user_idx uid_u
    ON uid_u.idx = MOD(t.idx + s.k * 27183 + 7, u.n)
WHERE t.user_id <> u.user_id
GROUP BY u.user_id;

SET SESSION unique_checks = 1;
SET SESSION foreign_key_checks = 1;

DROP TEMPORARY TABLE IF EXISTS tmp_mock_user_idx;
