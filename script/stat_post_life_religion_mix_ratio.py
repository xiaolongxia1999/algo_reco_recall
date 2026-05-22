#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
统计推荐下发、真实曝光、点击中帖子的生活/宗教/混合/其他/无记录占比。

数据源：
- Doris 下发：ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode
- Doris 行为：ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
  - 曝光 post_oper_type=2
  - 点击 post_oper_type in (3, 4)
- MySQL：muslim_recommend.ummah_post_feature（recommended_tags，逗号分隔）

下发关联行为：按 user_id、post_id、session_id、dt 与行为日志 inner join，仅保留能关联上的记录。

分组（按 response_strategyflag 筛选）：
- 汇总：对照组(post-new+post-old)、实验组(post-new-b+post-old-b)
- 明细：post-new、post-new-b、post-old、post-old-b（分新老用户对比）

MySQL 标签缓存：data/ummah_post_feature_cache/，有缓存则下次直接读本地。

每行 response_data 为一页下发结果（JSON 数组），解析 Map.id 得到帖子 post_id。

输出（Spark 结束后打印）：
- 汇总：对照组、实验组
- 明细：post-new、post-new-b、post-old、post-old-b
- 各组均含：下发、真实曝光、点击 的五类/三类占比（不展示四类）
- ummah_post_feature 库表五类/三类占比

用法：
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20 --limit 1000
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20 --tag-ratio-threshold 0.7
"""

from __future__ import annotations

import argparse
import json
import os
import os.path as osp
import sys
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Tuple

import pandas as pd

ROOT_DIR = osp.dirname(osp.dirname(osp.abspath(__file__)))
SRC_DIR = osp.join(ROOT_DIR, "src")
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from pyspark.sql import functions as F
from pyspark.sql import types as T

from conf.system import PathConfig
from lib import log
from spark_util import _init_spark
from utils import common_util
from utils.doris_cfg_util import doris_read_props
from utils.mysql_util import get_mysql_db_connector, to_pandas_with_chunks
from utils.spark_util import DorisHelper

LIFE_TAGS: FrozenSet[str] = frozenset(
    [
        "书法",
        "绘画",
        "艺术设计",
        "婚姻",
        "教育",
        "亲情",
        "爱情",
        "友情",
        "学校生活",
        "工作",
        "生活技巧",
        "户外活动",
        "宗教旅行",
        "自然风景",
        "城市风景",
        "烘焙",
        "美食",
        "咖啡",
        "花卉园艺",
        "日常生活",
        "猫咪",
        "家庭宠物",
        "宠物喂养",
        "体育赛事",
        "时事热点",
        "科技资讯",
        "政治",
        "语言学习",
    ]
)

RELIGIOUS_TAGS: FrozenSet[str] = frozenset(
    [
        "信真主（认主独一/Tawheed）",
        "真主名",
        "古兰经原文",
        "古兰经诵读",
        "Tafseer(古兰经注解)",
        "古兰经故事",
        "圣训",
        "圣训集",
        "圣训学",
        "圣行实践",
        "洁净",
        "礼拜",
        "周五礼拜",
        "Dua",
        "祝福先知",
        "斋月",
        "斋戒",
        "开斋节",
        "Hajj（朝觐）",
        "清真寺",
        "伊斯兰建筑",
        "伊斯兰服饰",
        "Hijab",
        "其他",
    ]
)

POST_CATEGORY_NO_RECORD = "无记录"
POST_CATEGORY_LIFE = "生活帖"
POST_CATEGORY_RELIGIOUS = "宗教帖"
POST_CATEGORY_MIXED = "混合帖"
POST_CATEGORY_OTHER = "其他类"
# 五类（分母=全部记录）：无记录+生活+宗教+混合+其他
CATEGORIES_5 = (
    POST_CATEGORY_NO_RECORD,
    POST_CATEGORY_LIFE,
    POST_CATEGORY_RELIGIOUS,
    POST_CATEGORY_MIXED,
    POST_CATEGORY_OTHER,
)
# 三类（分母=生活+宗教+混合之和，不含无记录、其他类）
CATEGORIES_3 = (POST_CATEGORY_LIFE, POST_CATEGORY_RELIGIOUS, POST_CATEGORY_MIXED)

GROUP_CONTROL = "对照组"
GROUP_EXPERIMENT = "实验组"

# 汇总组 + 4 个策略明细组
GROUP_CONFIG_AGGREGATE: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    (GROUP_CONTROL, ("post-new", "post-old")),
    (GROUP_EXPERIMENT, ("post-new-b", "post-old-b")),
)
GROUP_CONFIG_STRATEGY: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("post-new", ("post-new",)),
    ("post-new-b", ("post-new-b",)),
    ("post-old", ("post-old",)),
    ("post-old-b", ("post-old-b",)),
)
GROUP_CONFIG_ALL: Tuple[Tuple[str, Tuple[str, ...]], ...] = GROUP_CONFIG_AGGREGATE + GROUP_CONFIG_STRATEGY

POST_FEATURE_CACHE_DIR = osp.join(PathConfig.DATA_DIR, "ummah_post_feature_cache")

DORIS_DELIVERY_TABLE = "ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode"
DORIS_EXPOSURE_TABLE = "ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode"
SCENARIO_POST_RECOMMEND = "post_recommend"
POST_OPER_EXPOSURE = 2
POST_OPER_CLICK_TYPES = (3, 4)  # 3=浏览帖子详情, 4=浏览图片详情

# 统计渠道：(结果字段名, 日志展示名)
STAT_CHANNELS = (
    ("delivery", "推荐下发"),
    ("real_exposure", "真实曝光"),
    ("click", "点击"),
)


def _parse_tags(recommended_tags: Optional[str]) -> List[str]:
    if recommended_tags is None:
        return []
    s = str(recommended_tags).strip()
    if not s:
        return []
    parts = [t.strip() for t in s.split(",")]
    return [t for t in parts if t]


def _classify_by_tag_ratio(tags: List[str], tag_ratio_threshold: float) -> str:
    """
    有标签帖子归类：
    - 其他类：含生活/宗教以外标签
    - 混合帖：同时含生活类与宗教类标签，且不含其他类标签
    - 生活帖 / 宗教帖：仅含对应类标签且占比 >= 阈值
    - 其余有标签但未达上述条件 -> 其他类
    """
    if not tags:
        return POST_CATEGORY_OTHER

    has_other_tag = any(t not in LIFE_TAGS and t not in RELIGIOUS_TAGS for t in tags)
    if has_other_tag:
        return POST_CATEGORY_OTHER

    has_life_tag = any(t in LIFE_TAGS for t in tags)
    has_rel_tag = any(t in RELIGIOUS_TAGS for t in tags)
    if has_life_tag and has_rel_tag:
        return POST_CATEGORY_MIXED

    n = len(tags)
    life_ratio = sum(1 for t in tags if t in LIFE_TAGS) / n
    rel_ratio = sum(1 for t in tags if t in RELIGIOUS_TAGS) / n
    if life_ratio >= tag_ratio_threshold:
        return POST_CATEGORY_LIFE
    if rel_ratio >= tag_ratio_threshold:
        return POST_CATEGORY_RELIGIOUS
    return POST_CATEGORY_OTHER


def classify_post_category(recommended_tags: Optional[str], tag_ratio_threshold: float = 1.0) -> str:
    return _classify_by_tag_ratio(_parse_tags(recommended_tags), tag_ratio_threshold)


def _build_classify_udf(tag_ratio_threshold: float):
    threshold = float(tag_ratio_threshold)
    life_bc = LIFE_TAGS
    religious_bc = RELIGIOUS_TAGS

    def _classify(recommended_tags: Optional[str]) -> str:
        tags = _parse_tags(recommended_tags)
        if not tags:
            return POST_CATEGORY_OTHER
        if any(t not in life_bc and t not in religious_bc for t in tags):
            return POST_CATEGORY_OTHER
        if any(t in life_bc for t in tags) and any(t in religious_bc for t in tags):
            return POST_CATEGORY_MIXED
        n = len(tags)
        life_ratio = sum(1 for t in tags if t in life_bc) / n
        rel_ratio = sum(1 for t in tags if t in religious_bc) / n
        if life_ratio >= threshold:
            return POST_CATEGORY_LIFE
        if rel_ratio >= threshold:
            return POST_CATEGORY_RELIGIOUS
        return POST_CATEGORY_OTHER

    return F.udf(_classify, T.StringType())


def _extract_post_ids(response_data: Optional[str]) -> List[str]:
    if response_data is None:
        return []
    s = str(response_data).strip()
    if not s:
        return []
    try:
        arr = json.loads(s)
    except (json.JSONDecodeError, TypeError):
        return []
    if not isinstance(arr, list):
        return []
    ids = []
    for item in arr:
        if not isinstance(item, dict):
            continue
        pid = item.get("id")
        if pid is not None and str(pid).strip():
            ids.append(str(pid).strip())
    return ids


def _build_extract_post_ids_udf():
    return F.udf(_extract_post_ids, T.ArrayType(T.StringType()))


def _sql_in_str(values: Sequence[str]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _load_delivery_log_df(
    doris_helper: DorisHelper, dt: str, strategy_flags: Sequence[str], limit: Optional[int] = None
):
    limit_clause = f"\n        LIMIT {int(limit)}" if limit is not None else ""
    sql = f"""
        SELECT
            CAST(userid AS BIGINT) AS user_id,
            TRIM(CAST(response_sessionid AS STRING)) AS session_id,
            CAST(dt AS STRING) AS dt,
            response_strategyflag,
            response_data
        FROM {DORIS_DELIVERY_TABLE}
        WHERE dt = '{dt}'
          AND name = 'muslimRecommend'
          AND response_strategyflag IN ({_sql_in_str(strategy_flags)})
          AND scenario = '{SCENARIO_POST_RECOMMEND}'
          AND response_sessionid IS NOT NULL
          AND TRIM(CAST(response_sessionid AS STRING)) <> ''
          AND response_data IS NOT NULL
          AND TRIM(CAST(response_data AS STRING)) <> ''{limit_clause}
    """.strip()
    log.logger.info(
        "load delivery log from doris, response_strategyflag in (%s), scenario=%s, dt=%s%s",
        ", ".join(strategy_flags),
        SCENARIO_POST_RECOMMEND,
        dt,
        f", limit={limit}" if limit is not None else "",
    )
    return doris_helper.doris_jdbc_read(sql, is_table=False, database=doris_helper.props["database"])


def _delivery_to_delivered_posts_df(df_delivery, extract_udf):
    """展开下发结果，保留与曝光关联所需的 user_id/post_id/session_id/dt。"""
    delivery_rows = df_delivery.count()
    log.logger.info("[spark] delivery log rows=%s", delivery_rows)
    if delivery_rows == 0:
        return None, 0

    df_posts = (
        df_delivery.withColumn("post_ids", extract_udf(F.col("response_data")))
        .select(
            F.col("user_id"),
            F.col("session_id"),
            F.col("dt"),
            F.explode("post_ids").alias("post_id"),
        )
        .filter(
            F.col("post_id").isNotNull()
            & (F.trim(F.col("post_id")) != "")
            & F.col("user_id").isNotNull()
            & F.col("session_id").isNotNull()
            & (F.trim(F.col("session_id")) != "")
        )
        .select(
            F.col("user_id"),
            F.trim(F.col("post_id")).alias("post_id"),
            F.trim(F.col("session_id")).alias("session_id"),
            F.col("dt"),
        )
    )
    post_total = df_posts.count()
    log.logger.info("[spark] exploded delivered posts=%s (from delivery rows=%s)", post_total, delivery_rows)
    return df_posts, delivery_rows


def _load_post_oper_df(doris_helper: DorisHelper, dt: str, oper_types: Sequence[int], log_label: str):
    oper_in = ", ".join(str(int(x)) for x in oper_types)
    sql = f"""
        SELECT
            CAST(user_id AS BIGINT) AS user_id,
            TRIM(CAST(post_id AS STRING)) AS post_id,
            TRIM(CAST(session_id AS STRING)) AS session_id,
            CAST(dt AS STRING) AS dt
        FROM {DORIS_EXPOSURE_TABLE}
        WHERE dt = '{dt}'
          AND post_oper_type IN ({oper_in})
          AND user_id IS NOT NULL
          AND post_id IS NOT NULL
          AND TRIM(CAST(post_id AS STRING)) <> ''
          AND session_id IS NOT NULL
          AND TRIM(CAST(session_id AS STRING)) <> ''
    """.strip()
    log.logger.info("load %s from doris, post_oper_type in (%s), dt=%s", log_label, oper_in, dt)
    df_oper = doris_helper.doris_jdbc_read(sql, is_table=False, database=doris_helper.props["database"])
    log.logger.info("[spark] %s log rows=%s", log_label, df_oper.count())
    return df_oper


def _load_exposure_df(doris_helper: DorisHelper, dt: str):
    return _load_post_oper_df(doris_helper, dt, (POST_OPER_EXPOSURE,), "exposure")


def _load_click_df(doris_helper: DorisHelper, dt: str):
    return _load_post_oper_df(doris_helper, dt, POST_OPER_CLICK_TYPES, "click")


def _join_delivered_behavior(df_delivered, df_behavior, group_name: str, behavior_label: str):
    """下发记录 inner join 行为日志（曝光/点击等）。"""
    delivered_cnt = df_delivered.count()
    df_joined = df_delivered.join(df_behavior, on=["user_id", "post_id", "session_id", "dt"], how="inner")
    matched_cnt = df_joined.count()
    log.logger.info(
        "[spark] %s %s: delivered_posts=%s, matched=%s, match_rate=%.4f%%",
        group_name,
        behavior_label,
        delivered_cnt,
        matched_cnt,
        (100.0 * matched_cnt / delivered_cnt) if delivered_cnt else 0.0,
    )
    return df_joined, matched_cnt


def _post_feature_cache_paths(limit: Optional[int]) -> Tuple[str, str]:
    os.makedirs(POST_FEATURE_CACHE_DIR, exist_ok=True)
    key = "full" if limit is None else f"limit_{int(limit)}"
    parquet_path = osp.join(POST_FEATURE_CACHE_DIR, f"ummah_post_feature_{key}.parquet")
    csv_path = osp.join(POST_FEATURE_CACHE_DIR, f"ummah_post_feature_{key}.csv.gz")
    return parquet_path, csv_path


def _read_post_feature_cache(limit: Optional[int]) -> Optional[pd.DataFrame]:
    parquet_path, csv_path = _post_feature_cache_paths(limit)
    if osp.isfile(parquet_path):
        log.logger.info("load post feature from local cache: %s", parquet_path)
        return pd.read_parquet(parquet_path)
    if osp.isfile(csv_path):
        log.logger.info("load post feature from local cache: %s", csv_path)
        return pd.read_csv(csv_path, compression="gzip")
    return None


def _save_post_feature_cache(pdf: pd.DataFrame, limit: Optional[int]) -> None:
    parquet_path, csv_path = _post_feature_cache_paths(limit)
    try:
        pdf.to_parquet(parquet_path, index=False)
        log.logger.info("saved post feature cache: %s, rows=%s", parquet_path, pdf.shape[0])
    except Exception as e:
        log.logger.warning("save parquet cache failed (%s), fallback to csv.gz", e)
        pdf.to_csv(csv_path, index=False, compression="gzip")
        log.logger.info("saved post feature cache: %s, rows=%s", csv_path, pdf.shape[0])


def _fetch_ummah_post_feature_pdf(limit: Optional[int], refresh_cache: bool = False) -> pd.DataFrame:
    """从 MySQL 拉取 ummah_post_feature，优先读本地缓存。"""
    if not refresh_cache:
        cached = _read_post_feature_cache(limit)
        if cached is not None and not cached.empty:
            return cached

    limit_clause = f"\n        LIMIT {int(limit)}" if limit is not None else ""
    sql = f"""
        SELECT
            CAST(id AS CHAR) AS post_id,
            recommended_tags
        FROM muslim_recommend.ummah_post_feature{limit_clause}
    """.strip()
    mysql_props = common_util.read_yml_as_dict(osp.join(PathConfig.CONF_DIR, "common.yaml")).mysql
    conn = get_mysql_db_connector(mysql_props.database, **mysql_props)
    try:
        pdf = to_pandas_with_chunks(sql, conn=conn, chunk_size=20000)
    finally:
        try:
            conn.close()
        except Exception:
            pass

    if pdf is None or pdf.shape[0] == 0:
        raise SystemExit("empty mysql ummah_post_feature result")
    if "post_id" not in pdf.columns or "recommended_tags" not in pdf.columns:
        raise SystemExit(f"mysql tags must have post_id,recommended_tags; got={list(pdf.columns)}")

    log.logger.info(
        "mysql ummah_post_feature loaded: rows=%s%s",
        pdf.shape[0],
        f", limit={limit}" if limit is not None else "",
    )
    _save_post_feature_cache(pdf, limit)
    return pdf


def _category_for_feature_tags(recommended_tags: Any, tag_ratio_threshold: float) -> str:
    """ummah_post_feature 表单行：无/空标签为无记录，否则按占比阈值分类。"""
    if recommended_tags is None:
        return POST_CATEGORY_NO_RECORD
    s = str(recommended_tags).strip()
    if not s or s.lower() == "nan":
        return POST_CATEGORY_NO_RECORD
    return classify_post_category(s, tag_ratio_threshold)


def _stat_ummah_post_feature_table(
    limit: Optional[int], tag_ratio_threshold: float, refresh_cache: bool = False
) -> Dict[str, Any]:
    """统计 muslim_recommend.ummah_post_feature 库中帖子分布（按 post_id 去重）。"""
    try:
        pdf = _fetch_ummah_post_feature_pdf(limit, refresh_cache=refresh_cache)
    except SystemExit:
        log.logger.warning("ummah_post_feature table is empty")
        return {
            "record_total": 0,
            "no_tag_rows": 0,
            "total_3": 0,
            "by_cat_5": {},
            "by_cat_3": {},
        }

    pdf = pdf.drop_duplicates(subset=["post_id"], keep="first")
    by_cat_5 = {cat: 0 for cat in CATEGORIES_5}
    for _, row in pdf.iterrows():
        cat = _category_for_feature_tags(row["recommended_tags"], tag_ratio_threshold)
        by_cat_5[cat] = by_cat_5.get(cat, 0) + 1

    record_total = int(pdf.shape[0])
    no_tag_rows = int(by_cat_5.get(POST_CATEGORY_NO_RECORD, 0))
    by_cat_3 = {cat: int(by_cat_5.get(cat, 0)) for cat in CATEGORIES_3}
    total_3 = sum(by_cat_3.values())
    log.logger.info(
        "ummah_post_feature table stat done: posts=%s%s, no_tag=%s, tagged_3sum=%s",
        record_total,
        f", limit={limit}" if limit is not None else "",
        no_tag_rows,
        total_3,
    )
    return {
        "record_total": record_total,
        "no_tag_rows": no_tag_rows,
        "total_3": total_3,
        "by_cat_5": by_cat_5,
        "by_cat_3": by_cat_3,
    }


def _load_post_tags_df(spark, limit: Optional[int] = None, refresh_cache: bool = False):
    pdf = _fetch_ummah_post_feature_pdf(limit, refresh_cache=refresh_cache)
    pdf = pdf.drop_duplicates(subset=["post_id"], keep="first")
    pdf = pdf[
        pdf["recommended_tags"].notna()
        & (pdf["recommended_tags"].astype(str).str.strip() != "")
    ]
    if pdf.shape[0] == 0:
        raise SystemExit("no post with recommended_tags in ummah_post_feature cache/mysql result")

    log.logger.info("post tags for join: rows=%s (from cache or mysql)", pdf.shape[0])
    records = pdf[["post_id", "recommended_tags"]].astype(str).values.tolist()
    return spark.sparkContext.parallelize(records).toDF(["post_id", "recommended_tags"])


def _log_ratio(title: str, counts: dict, total: int, categories):
    log.logger.info("======== %s ========", title)
    log.logger.info("总量: %s", total)
    for cat in categories:
        c = int(counts.get(cat, 0))
        pct = (100.0 * c / total) if total else 0.0
        log.logger.info("  %s: count=%s, ratio=%.4f%%", cat, c, pct)
    cat_sum = sum(int(counts.get(cat, 0)) for cat in categories)
    log.logger.info("  合计: count=%s (占比分母=%s)", cat_sum, total)


def _log_one_group_stat(stat: Dict[str, Any]):
    group_name = stat["group_name"]
    strategy_flags = stat["strategy_flags"]
    log.logger.info("")
    log.logger.info("---------- %s ----------", group_name)
    log.logger.info(
        "  过滤条件: response_strategyflag in (%s), scenario=%s, response_sessionid 非空",
        ", ".join(strategy_flags),
        SCENARIO_POST_RECOMMEND,
    )
    log.logger.info("  下发日志行数: %s", stat["delivery_rows"])

    delivery = stat["delivery"]
    log.logger.info("  --- 推荐下发 ---")
    log.logger.info("  下发帖子记录数(展开后): %s", delivery["record_total"])
    if delivery["record_total"] == 0:
        log.logger.info("  无下发帖子数据")
    else:
        log.logger.info("  特征表无记录数: %s", delivery["no_tag_rows"])
        _log_ratio(
            f"{group_name} 下发【五类】无记录+生活+宗教+混合+其他",
            delivery["by_cat_5"],
            delivery["record_total"],
            CATEGORIES_5,
        )
        _log_ratio(
            f"{group_name} 下发【三类】生活+宗教+混合（分母=三类之和）",
            delivery["by_cat_3"],
            delivery["total_3"],
            CATEGORIES_3,
        )

    real_exp = stat["real_exposure"]
    log.logger.info("  --- 真实曝光（下发 inner join 曝光 post_oper_type=2，关联键 user_id/post_id/session_id/dt）---")
    log.logger.info("  真实曝光记录数: %s", real_exp["record_total"])
    if real_exp["record_total"] == 0:
        log.logger.info("  无真实曝光数据")
    else:
        log.logger.info("  特征表无记录数: %s", real_exp["no_tag_rows"])
        _log_ratio(
            f"{group_name} 真实曝光【五类】无记录+生活+宗教+混合+其他",
            real_exp["by_cat_5"],
            real_exp["record_total"],
            CATEGORIES_5,
        )
        _log_ratio(
            f"{group_name} 真实曝光【三类】生活+宗教+混合（分母=三类之和）",
            real_exp["by_cat_3"],
            real_exp["total_3"],
            CATEGORIES_3,
        )

    click_stat = stat["click"]
    log.logger.info(
        "  --- 点击（下发 inner join 行为 post_oper_type in (3,4)，关联键 user_id/post_id/session_id/dt）---"
    )
    log.logger.info("  点击记录数: %s", click_stat["record_total"])
    if click_stat["record_total"] == 0:
        log.logger.info("  无点击数据")
    else:
        log.logger.info("  特征表无记录数: %s", click_stat["no_tag_rows"])
        _log_ratio(
            f"{group_name} 点击【五类】无记录+生活+宗教+混合+其他",
            click_stat["by_cat_5"],
            click_stat["record_total"],
            CATEGORIES_5,
        )
        _log_ratio(
            f"{group_name} 点击【三类】生活+宗教+混合（分母=三类之和）",
            click_stat["by_cat_3"],
            click_stat["total_3"],
            CATEGORIES_3,
        )


def _pct_str(count: int, total: int) -> str:
    return f"{(100.0 * count / total):.4f}" if total else "0.0000"


def _append_category_rows(
    rows: List[Dict[str, str]],
    group_name: str,
    channel: str,
    include_no_record: bool,
    categories: Sequence[str],
    counts: Dict,
    total: int,
) -> None:
    for cat in categories:
        c = int(counts.get(cat, 0))
        rows.append(
            {
                "分组": group_name,
                "渠道": channel,
                "帖子类型": cat,
                "是否包含(无记录)": "是" if include_no_record else "否",
                "帖子数": str(c),
                "占比": _pct_str(c, total),
            }
        )


def _build_distribution_table_rows(summary: Dict[str, Any]) -> List[Dict[str, str]]:
    """帖子分发分布：对照组/实验组 × 下发/曝光/点击。"""
    rows: List[Dict[str, str]] = []
    agg_names = {GROUP_CONTROL, GROUP_EXPERIMENT}
    for stat in summary["stats"]:
        if stat["group_name"] not in agg_names:
            continue
        group_name = stat["group_name"]
        for channel_key, channel_label in STAT_CHANNELS:
            s = stat[channel_key]
            _append_category_rows(
                rows, group_name, channel_label, True, CATEGORIES_5, s["by_cat_5"], s["record_total"]
            )
            _append_category_rows(
                rows, group_name, channel_label, False, CATEGORIES_3, s["by_cat_3"], s["total_3"]
            )
    return rows


def _build_feature_table_rows(summary: Dict[str, Any]) -> List[Dict[str, str]]:
    """业务库帖子分布：ummah_post_feature。"""
    rows: List[Dict[str, str]] = []
    ft = summary.get("feature_table_stat")
    if not ft or ft["record_total"] == 0:
        return rows
    _append_category_rows(
        rows, "ummah_post_feature", "业务库", True, CATEGORIES_5, ft["by_cat_5"], ft["record_total"]
    )
    _append_category_rows(
        rows, "ummah_post_feature", "业务库", False, CATEGORIES_3, ft["by_cat_3"], ft["total_3"]
    )
    return rows


def _print_excel_tables(summary: Dict[str, Any]) -> None:
    columns = ["分组", "渠道", "帖子类型", "是否包含(无记录)", "帖子数", "占比"]
    tables = (
        ("帖子分发分布", _build_distribution_table_rows(summary)),
        ("业务库帖子分布", _build_feature_table_rows(summary)),
    )
    log.logger.info("")
    log.logger.info("=" * 60)
    log.logger.info("Excel 粘贴表（Tab 分隔，复制下方行到 Excel）")
    log.logger.info("=" * 60)
    for title, rows in tables:
        log.logger.info("")
        log.logger.info("【%s】", title)
        log.logger.info("\t".join(columns))
        for row in rows:
            log.logger.info("\t".join(row[c] for c in columns))


def _log_conclusion(summary: Dict[str, Any]):
    log.logger.info("")
    log.logger.info("=" * 60)
    log.logger.info("统计结论（Spark 任务已结束）")
    log.logger.info("=" * 60)
    log.logger.info(
        "分区日期 dt=%s, limit=%s, 标签占比阈值=%s, 标签缓存目录=%s",
        summary["dt"],
        summary["limit"],
        summary["tag_ratio_threshold"],
        POST_FEATURE_CACHE_DIR,
    )

    agg_names = {GROUP_CONTROL, GROUP_EXPERIMENT}
    agg_stats = [s for s in summary["stats"] if s["group_name"] in agg_names]
    detail_stats = [s for s in summary["stats"] if s["group_name"] not in agg_names]

    log.logger.info("")
    log.logger.info("######## 汇总组：对照组 / 实验组 ########")
    for stat in agg_stats:
        _log_one_group_stat(stat)

    log.logger.info("")
    log.logger.info("######## 策略明细：post-new / post-new-b / post-old / post-old-b ########")
    for stat in detail_stats:
        _log_one_group_stat(stat)

    ft = summary.get("feature_table_stat")
    if ft is not None:
        log.logger.info("")
        log.logger.info("---------- 库表 muslim_recommend.ummah_post_feature ----------")
        if summary["limit"] is not None:
            log.logger.info("  (受 --limit 限制，仅为库表前 N 行帖子样本)")
        log.logger.info("  帖子数(按 post_id 去重): %s", ft["record_total"])
        if ft["record_total"] == 0:
            log.logger.info("  无数据")
        else:
            log.logger.info("  无标签记录数: %s", ft["no_tag_rows"])
            _log_ratio(
                "ummah_post_feature 【五类】无记录+生活+宗教+混合+其他",
                ft["by_cat_5"],
                ft["record_total"],
                CATEGORIES_5,
            )
            _log_ratio(
                "ummah_post_feature 【三类】生活+宗教+混合（分母=三类之和）",
                ft["by_cat_3"],
                ft["total_3"],
                CATEGORIES_3,
            )

    _print_excel_tables(summary)

    log.logger.info("")
    log.logger.info("=" * 60)
    log.logger.info("统计结论输出完毕")
    log.logger.info("=" * 60)


def _count_by_category(df, group_col: str):
    return {r[group_col]: r["count"] for r in df.groupBy(group_col).count().collect()}


def _empty_category_stat() -> Dict[str, Any]:
    return {
        "record_total": 0,
        "no_tag_rows": 0,
        "total_3": 0,
        "by_cat_5": {},
        "by_cat_3": {},
    }


def _stat_posts_category(df_posts, df_tags, classify_udf, label: str) -> Dict[str, Any]:
    record_total = df_posts.count() if df_posts is not None else 0
    if record_total == 0:
        return _empty_category_stat()

    df_joined = (
        df_posts.select("post_id")
        .join(df_tags, on="post_id", how="left")
        .withColumn(
            "post_category",
            F.when(F.col("recommended_tags").isNull(), F.lit(POST_CATEGORY_NO_RECORD)).otherwise(
                classify_udf(F.col("recommended_tags"))
            ),
        )
    )

    joined_total = df_joined.count()
    if joined_total != record_total:
        log.logger.warning(
            "[spark] %s join 后行数=%s 与记录数=%s 不一致，请检查标签表 post_id 是否重复",
            label,
            joined_total,
            record_total,
        )
        record_total = joined_total

    no_tag_rows = df_joined.filter(F.col("post_category") == POST_CATEGORY_NO_RECORD).count()
    by_cat_5 = _count_by_category(df_joined, "post_category")
    by_cat_3 = {cat: int(by_cat_5.get(cat, 0)) for cat in CATEGORIES_3}
    total_3 = sum(by_cat_3.values())
    log.logger.info(
        "[spark] %s 分类完成, records=%s, 无记录=%s, 三类合计(分母)=%s",
        label,
        record_total,
        no_tag_rows,
        total_3,
    )
    return {
        "record_total": record_total,
        "no_tag_rows": no_tag_rows,
        "total_3": total_3,
        "by_cat_5": by_cat_5,
        "by_cat_3": by_cat_3,
    }


def _stat_for_group(
    df_delivered,
    df_exposure,
    df_click,
    df_tags,
    classify_udf,
    group_name: str,
    strategy_flags: Sequence[str],
    delivery_rows: int,
) -> Dict[str, Any]:
    if df_delivered is None:
        return {
            "group_name": group_name,
            "strategy_flags": list(strategy_flags),
            "delivery_rows": delivery_rows,
            "delivery": _empty_category_stat(),
            "real_exposure": _empty_category_stat(),
            "click": _empty_category_stat(),
        }

    delivery_stat = _stat_posts_category(
        df_delivered, df_tags, classify_udf, f"{group_name} 下发"
    )
    df_real, _ = _join_delivered_behavior(df_delivered, df_exposure, group_name, "真实曝光")
    real_stat = _stat_posts_category(
        df_real, df_tags, classify_udf, f"{group_name} 真实曝光"
    )
    df_clicked, _ = _join_delivered_behavior(df_delivered, df_click, group_name, "点击")
    click_stat = _stat_posts_category(
        df_clicked, df_tags, classify_udf, f"{group_name} 点击"
    )
    return {
        "group_name": group_name,
        "strategy_flags": list(strategy_flags),
        "delivery_rows": delivery_rows,
        "delivery": delivery_stat,
        "real_exposure": real_stat,
        "click": click_stat,
    }


def run(
    dt: str,
    limit: Optional[int] = None,
    tag_ratio_threshold: float = 1.0,
    refresh_tags_cache: bool = False,
):
    summary: Dict[str, Any] = {
        "dt": dt,
        "limit": limit,
        "tag_ratio_threshold": tag_ratio_threshold,
        "stats": [],
    }
    spark = _init_spark()
    try:
        common_cfg = common_util.read_yml_as_dict(osp.join(PathConfig.CONF_DIR, "common.yaml"))
        doris_helper = DorisHelper(spark, doris_read_props(common_cfg))

        df_tags = _load_post_tags_df(spark, limit=limit, refresh_cache=refresh_tags_cache)
        log.logger.info("[spark] post tags for join: rows=%s", df_tags.count())

        classify_udf = _build_classify_udf(tag_ratio_threshold)
        extract_udf = _build_extract_post_ids_udf()
        log.logger.info(
            "[spark] tag_ratio_threshold=%s (生活/宗教类标签占比 >= 该值才归入对应类)",
            tag_ratio_threshold,
        )

        df_exposure = _load_exposure_df(doris_helper, dt)
        df_click = _load_click_df(doris_helper, dt)

        for group_name, strategy_flags in GROUP_CONFIG_ALL:
            df_delivery = _load_delivery_log_df(doris_helper, dt, strategy_flags, limit=limit)
            df_delivered, delivery_rows = _delivery_to_delivered_posts_df(df_delivery, extract_udf)
            summary["stats"].append(
                _stat_for_group(
                    df_delivered,
                    df_exposure,
                    df_click,
                    df_tags,
                    classify_udf,
                    group_name,
                    strategy_flags,
                    delivery_rows,
                )
            )

        sample = df_tags.limit(3).collect()
        for row in sample:
            py_cat = classify_post_category(row["recommended_tags"], tag_ratio_threshold)
            log.logger.info(
                "[spark] sample post_id=%s tags=%s -> %s",
                row["post_id"],
                row["recommended_tags"][:80],
                py_cat,
            )
    finally:
        spark.stop()
        log.logger.info("[spark] spark session stopped")

    summary["feature_table_stat"] = _stat_ummah_post_feature_table(
        limit, tag_ratio_threshold, refresh_cache=refresh_tags_cache
    )
    _log_conclusion(summary)


def _parse_args():
    p = argparse.ArgumentParser(
        description="统计推荐下发/真实曝光帖子分类占比（对照组/实验组 + 4策略明细）"
    )
    p.add_argument("--dt", required=True, help="分区日期 yyyy-MM-dd")
    p.add_argument(
        "--limit",
        type=int,
        default=None,
        help="demo 模式：限制下发日志表与 MySQL 标签表读取行数；不指定则全量",
    )
    p.add_argument(
        "--tag-ratio-threshold",
        type=float,
        default=1.0,
        help="生活/宗教帖判定阈值：该类标签数占帖子标签总数比例需>=该值(0~1)。默认1.0(100%%)；0.7表示70%%",
    )
    p.add_argument(
        "--refresh-tags-cache",
        action="store_true",
        help="强制从 MySQL 重新拉取 ummah_post_feature 并覆盖本地缓存",
    )
    return p.parse_args()


def main():
    args = _parse_args()
    log_path = osp.join(PathConfig.LOG_DIR, "stat_post_life_religion_mix_ratio")
    os.makedirs(PathConfig.LOG_DIR, exist_ok=True)
    log.init_logger("script", filename=log_path)
    log.logger.info(
        "start stat_post_life_religion_mix_ratio, dt=%s, limit=%s, tag_ratio_threshold=%s",
        args.dt,
        args.limit,
        args.tag_ratio_threshold,
    )
    log.logger.info("life_tags=%s, religious_tags=%s", len(LIFE_TAGS), len(RELIGIOUS_TAGS))
    if args.limit is not None and args.limit <= 0:
        raise SystemExit("--limit must be a positive integer")
    if not (0 < args.tag_ratio_threshold <= 1):
        raise SystemExit("--tag-ratio-threshold must be in (0, 1]")
    run(
        args.dt,
        limit=args.limit,
        tag_ratio_threshold=args.tag_ratio_threshold,
        refresh_tags_cache=args.refresh_tags_cache,
    )
    log.logger.info("done")


if __name__ == "__main__":
    main()
