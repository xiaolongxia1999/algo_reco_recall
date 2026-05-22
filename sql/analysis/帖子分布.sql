-- =============================================================================
-- 在 Doris 上分析 ai_muslim.ai_muslim_algo_rec_recall_post_list.post_list
--
-- 落盘格式与 utils/common_util.compress_to_gzip_base64 / decompress_from_gzip_base64 一致：
--   UTF-8 文本（JSON 对象，键为 item id 字符串，值为 score） -> gzip.compress -> base64
--
-- Doris 内置字符串函数：
--   FROM_BASE64(str)  — Base64 解码（得到 gzip 二进制字节，按 VARCHAR/STRING 承载）
--   UNCOMPRESS(str)   — 仅适用于 COMPRESS() 的输出（zlib/MySQL 格式），不能解 Python gzip 流
--
-- 因此：用 FROM_BASE64 完成「Base64 解出 gzip 包」；gzip 解压与 Python 侧一致须用 UDF（推荐内联
-- Python UDF，标准库 gzip+base64，无外部依赖）或离线落明文列后改查该列。
-- 若表上已有解压后的 JSON 明文列（如 post_list_plain），可将 decoded CTE 改为直连该列作为 j_json，
-- 并去掉 decompress_from_gzip_base64 调用。
-- 少数发行版若提供 gunzip/gzip 类内置，可将 j_json 替换为「该函数(FROM_BASE64(trim(post_list)))」。
-- 本文件不再附 ClickHouse 写法。
-- =============================================================================
--
-- ---- 第一步（每个集群一次）：创建与 common_util 等价的解压函数（需 BE 开启 Python UDF，runtime_version 改为实际版本）
-- DROP FUNCTION IF EXISTS decompress_from_gzip_base64(STRING);
--
-- CREATE FUNCTION decompress_from_gzip_base64(STRING)
-- RETURNS STRING
-- PROPERTIES (
--     "type" = "PYTHON_UDF",
--     "symbol" = "evaluate",
--     "runtime_version" = "3.10.12",
--     "always_nullable" = "true"
-- )
-- AS $$
-- import base64
-- import gzip
--
-- def evaluate(base64_data):
--     if base64_data is None:
--         return None
--     t = base64_data.strip()
--     if not t:
--         return None
--     compressed_data = base64.b64decode(t)
--     decompressed_data = gzip.decompress(compressed_data)
--     try:
--         return decompressed_data.decode("utf-8", errors="replace")
--     except Exception:
--         return decompressed_data.decode("utf-8", errors="replace")
-- $$;
--
-- =============================================================================
-- 第二步：统计（按需打开分区条件）
-- Python json.dumps 在非标准场景可出现裸 token："..." : NaN，严格 JSON 会失败，
-- 故保留对解压后文本的 REGEXP 检测；同时用 json_valid 统计「严格 JSON」行数。
-- =============================================================================

WITH decoded AS (
    SELECT
          recall_partition
        -- 仅 Doris 内置：Base64 -> gzip 二进制（便于对账 length；不可当 UTF-8 文本直接解析）
        , from_base64(trim(post_list)) AS post_list_gzip_bin
        -- 与 utils.common_util.decompress_from_gzip_base64 一致：gzip+base64 -> UTF-8 JSON 字符串
        -- , decompress_from_gzip_base64(trim(post_list)) AS j_json
    FROM ai_muslim.ai_muslim_algo_rec_recall_post_list
    WHERE post_list IS NOT NULL
      AND trim(post_list) <> ''
      -- AND dt = '{{dt}}'
),
flagged AS (
    SELECT
          recall_partition
        , j_json IS NOT NULL AS decode_ok
        , if(j_json IS NOT NULL, json_valid(j_json), NULL) AS json_valid_flag
        , j_json IS NOT NULL
          AND (
                j_json REGEXP ':\\s*NaN\\b'
             OR j_json REGEXP ':\\s*nan\\b'
             OR j_json REGEXP ':\\s*NAN\\b'
          ) AS has_nan_in_vals
    FROM decoded
),
agg AS (
    SELECT
          recall_partition
        , count(*) AS total_rows
        , sum(if(decode_ok, 1, 0)) AS rows_decode_ok
        , sum(if(json_valid_flag = 1, 1, 0)) AS rows_strict_json_valid
        , sum(if(has_nan_in_vals, 1, 0)) AS rows_with_nan_in_post_list
    FROM flagged
    GROUP BY recall_partition
)
SELECT
      recall_partition
    , total_rows
    , rows_decode_ok
    , rows_strict_json_valid
    , rows_with_nan_in_post_list
    , round(rows_with_nan_in_post_list * 1.0 / nullif(total_rows, 0), 6) AS ratio_nan_token_in_vals
    , round(rows_strict_json_valid * 1.0 / nullif(total_rows, 0), 6) AS ratio_strict_json_valid
FROM agg
ORDER BY recall_partition;

-- =============================================================================
-- 可选：抽样查看解码后的召回 JSON 字符串（键值对均为动态字段时，在 SQL 层「展开」所有 key
-- 成本较高；一般在应用层 json.loads 或落仓 VARIANT/JSON 列再查）
-- =============================================================================
--
-- SELECT recall_partition, j_json
-- FROM (
--     SELECT
--           recall_partition
--         , decompress_from_gzip_base64(trim(post_list)) AS j_json
--     FROM ai_muslim.ai_muslim_algo_rec_recall_post_list
--     WHERE post_list IS NOT NULL AND trim(post_list) <> ''
--     LIMIT 20
-- ) t;
