#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
统计推荐下发日志、真实曝光中帖子的生活/宗教/混合/无记录占比。

数据源：
- Doris 下发：ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode
- Doris 曝光：ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode（post_oper_type=2）
- MySQL：muslim_recommend.ummah_post_feature（recommended_tags，逗号分隔）

真实曝光：下发记录按 user_id、post_id、session_id、dt 与曝光日志内关联，仅保留能关联上的记录。

分组（按实验策略 response_strategyflag 筛选，name 为推荐入口不参与分组）：
- 对照组：response_strategyflag in (post-new, post-old)，response_sessionid 非空，scenario=post_recommend
- 实验组：response_strategyflag in (post-new-b, post-old-b)，response_sessionid 非空，scenario=post_recommend

每行 response_data 为一页下发结果（JSON 数组），解析 Map.id 得到帖子 post_id。

输出（Spark 结束后打印）：
- 对照组/实验组：下发帖子、真实曝光帖子 各自的四类/三类占比
- ummah_post_feature 库表四类/三类占比

用法：
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20 --limit 1000
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20 --tag-ratio-threshold 0.7
  # --tag-ratio-threshold 1.0 等价于旧规则（生活/宗教类标签占比需 100%）
"""

from __future__ import annotations

import argparse
import json
import os
import os.path as osp
import sys
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Tuple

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
CATEGORIES_4 = (POST_CATEGORY_NO_RECORD, POST_CATEGORY_LIFE, POST_CATEGORY_RELIGIOUS, POST_CATEGORY_MIXED)
CATEGORIES_3 = (POST_CATEGORY_LIFE, POST_CATEGORY_RELIGIOUS, POST_CATEGORY_MIXED)

GROUP_CONTROL = "对照组"
GROUP_EXPERIMENT = "实验组"
# (分组名, 实验策略 response_strategyflag 取值)
GROUP_CONFIG: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    (GROUP_CONTROL, ("post-new", "post-old")),
    (GROUP_EXPERIMENT, ("post-new-b", "post-old-b")),
)

DORIS_DELIVERY_TABLE = "ods_muslim.ods_kafka_muslim_algo_biz_log_incr_explode"
DORIS_EXPOSURE_TABLE = "ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode"
SCENARIO_POST_RECOMMEND = "post_recommend"
POST_OPER_EXPOSURE = 2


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
    按标签占比归类（有标签帖子）：
    - 生活帖：生活类标签数 / 标签总数 >= 阈值
    - 宗教帖：宗教类标签数 / 标签总数 >= 阈值
    - 混合帖：其余（含两类均未达阈值、或两类同时达阈值）
    阈值为 1.0 时等价于旧规则（生活/宗教类标签占比需 100%）。
    """
    if not tags:
        return POST_CATEGORY_MIXED

    n = len(tags)
    life_cnt = sum(1 for t in tags if t in LIFE_TAGS)
    rel_cnt = sum(1 for t in tags if t in RELIGIOUS_TAGS)
    life_ratio = life_cnt / n
    rel_ratio = rel_cnt / n

    is_life = life_ratio >= tag_ratio_threshold
    is_rel = rel_ratio >= tag_ratio_threshold
    if is_life and is_rel:
        return POST_CATEGORY_MIXED
    if is_life:
        return POST_CATEGORY_LIFE
    if is_rel:
        return POST_CATEGORY_RELIGIOUS
    return POST_CATEGORY_MIXED


def classify_post_category(recommended_tags: Optional[str], tag_ratio_threshold: float = 0.7) -> str:
    return _classify_by_tag_ratio(_parse_tags(recommended_tags), tag_ratio_threshold)


def _build_classify_udf(tag_ratio_threshold: float):
    threshold = float(tag_ratio_threshold)
    life_bc = LIFE_TAGS
    religious_bc = RELIGIOUS_TAGS

    def _classify(recommended_tags: Optional[str]) -> str:
        tags = _parse_tags(recommended_tags)
        if not tags:
            return POST_CATEGORY_MIXED
        n = len(tags)
        life_cnt = sum(1 for t in tags if t in life_bc)
        rel_cnt = sum(1 for t in tags if t in religious_bc)
        life_ratio = life_cnt / n
        rel_ratio = rel_cnt / n
        is_life = life_ratio >= threshold
        is_rel = rel_ratio >= threshold
        if is_life and is_rel:
            return POST_CATEGORY_MIXED
        if is_life:
            return POST_CATEGORY_LIFE
        if is_rel:
            return POST_CATEGORY_RELIGIOUS
        return POST_CATEGORY_MIXED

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


def _load_exposure_df(doris_helper: DorisHelper, dt: str):
    sql = f"""
        SELECT
            CAST(user_id AS BIGINT) AS user_id,
            TRIM(CAST(post_id AS STRING)) AS post_id,
            TRIM(CAST(session_id AS STRING)) AS session_id,
            CAST(dt AS STRING) AS dt
        FROM {DORIS_EXPOSURE_TABLE}
        WHERE dt = '{dt}'
          AND post_oper_type = {POST_OPER_EXPOSURE}
          AND user_id IS NOT NULL
          AND post_id IS NOT NULL
          AND TRIM(CAST(post_id AS STRING)) <> ''
          AND session_id IS NOT NULL
          AND TRIM(CAST(session_id AS STRING)) <> ''
    """.strip()
    log.logger.info("load exposure log from doris, post_oper_type=2, dt=%s", dt)
    df_expo = doris_helper.doris_jdbc_read(sql, is_table=False, database=doris_helper.props["database"])
    expo_rows = df_expo.count()
    log.logger.info("[spark] exposure log rows=%s", expo_rows)
    return df_expo


def _join_real_exposure(df_delivered, df_exposure, group_name: str):
    """下发记录 inner join 曝光，剔除无曝光匹配的行。"""
    delivered_cnt = df_delivered.count()
    df_real = df_delivered.join(df_exposure, on=["user_id", "post_id", "session_id", "dt"], how="inner")
    real_cnt = df_real.count()
    log.logger.info(
        "[spark] %s real exposure: delivered_posts=%s, matched=%s, match_rate=%.4f%%",
        group_name,
        delivered_cnt,
        real_cnt,
        (100.0 * real_cnt / delivered_cnt) if delivered_cnt else 0.0,
    )
    return df_real, real_cnt


def _category_for_feature_tags(recommended_tags: Any, tag_ratio_threshold: float) -> str:
    """ummah_post_feature 表单行：无/空标签为无记录，否则按占比阈值分类。"""
    if recommended_tags is None:
        return POST_CATEGORY_NO_RECORD
    s = str(recommended_tags).strip()
    if not s or s.lower() == "nan":
        return POST_CATEGORY_NO_RECORD
    return classify_post_category(s, tag_ratio_threshold)


def _stat_ummah_post_feature_table(limit: Optional[int], tag_ratio_threshold: float) -> Dict[str, Any]:
    """统计 muslim_recommend.ummah_post_feature 库中帖子四类/三类分布（按 post_id 去重）。"""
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
        log.logger.warning("ummah_post_feature table is empty")
        return {
            "record_total": 0,
            "no_tag_rows": 0,
            "total_3": 0,
            "by_cat_4": {},
            "by_cat_3": {},
        }

    pdf = pdf.drop_duplicates(subset=["post_id"], keep="first")
    by_cat_4 = {cat: 0 for cat in CATEGORIES_4}
    for _, row in pdf.iterrows():
        cat = _category_for_feature_tags(row["recommended_tags"], tag_ratio_threshold)
        by_cat_4[cat] = by_cat_4.get(cat, 0) + 1

    record_total = int(pdf.shape[0])
    no_tag_rows = int(by_cat_4.get(POST_CATEGORY_NO_RECORD, 0))
    by_cat_3 = {cat: int(by_cat_4.get(cat, 0)) for cat in CATEGORIES_3}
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
        "by_cat_4": by_cat_4,
        "by_cat_3": by_cat_3,
    }


def _load_post_tags_df(spark, limit: Optional[int] = None):
    limit_clause = f"\n        LIMIT {int(limit)}" if limit is not None else ""
    sql = f"""
        SELECT
            CAST(id AS CHAR) AS post_id,
            recommended_tags
        FROM muslim_recommend.ummah_post_feature
        WHERE recommended_tags IS NOT NULL
          AND TRIM(recommended_tags) <> ''{limit_clause}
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
        raise SystemExit("empty mysql ummah_post_feature tags result")
    if "post_id" not in pdf.columns or "recommended_tags" not in pdf.columns:
        raise SystemExit(f"mysql tags must have post_id,recommended_tags; got={list(pdf.columns)}")

    log.logger.info(
        "mysql post tags loaded: rows=%s%s",
        pdf.shape[0],
        f", limit={limit}" if limit is not None else "",
    )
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


def _log_conclusion(summary: Dict[str, Any]):
    log.logger.info("")
    log.logger.info("=" * 60)
    log.logger.info("统计结论（Spark 任务已结束）")
    log.logger.info("=" * 60)
    log.logger.info(
        "分区日期 dt=%s, limit=%s, 标签占比阈值=%s",
        summary["dt"],
        summary["limit"],
        summary["tag_ratio_threshold"],
    )

    for stat in summary["stats"]:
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
                f"{group_name} 下发【四类】无记录+生活+宗教+混合",
                delivery["by_cat_4"],
                delivery["record_total"],
                CATEGORIES_4,
            )
            _log_ratio(
                f"{group_name} 下发【三类】生活+宗教+混合（分母=三类数量之和，不含无记录）",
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
                f"{group_name} 真实曝光【四类】无记录+生活+宗教+混合",
                real_exp["by_cat_4"],
                real_exp["record_total"],
                CATEGORIES_4,
            )
            _log_ratio(
                f"{group_name} 真实曝光【三类】生活+宗教+混合（分母=三类数量之和，不含无记录）",
                real_exp["by_cat_3"],
                real_exp["total_3"],
                CATEGORIES_3,
            )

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
                "ummah_post_feature 【四类】无记录+生活+宗教+混合",
                ft["by_cat_4"],
                ft["record_total"],
                CATEGORIES_4,
            )
            _log_ratio(
                "ummah_post_feature 【三类】生活+宗教+混合（分母=三类数量之和，不含无记录）",
                ft["by_cat_3"],
                ft["total_3"],
                CATEGORIES_3,
            )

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
        "by_cat_4": {},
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
    by_cat_4 = _count_by_category(df_joined, "post_category")
    by_cat_3 = {cat: int(by_cat_4.get(cat, 0)) for cat in CATEGORIES_3}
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
        "by_cat_4": by_cat_4,
        "by_cat_3": by_cat_3,
    }


def _stat_for_group(
    df_delivered,
    df_exposure,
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
        }

    delivery_stat = _stat_posts_category(
        df_delivered, df_tags, classify_udf, f"{group_name} 下发"
    )
    df_real, _real_cnt = _join_real_exposure(df_delivered, df_exposure, group_name)
    real_stat = _stat_posts_category(
        df_real, df_tags, classify_udf, f"{group_name} 真实曝光"
    )
    return {
        "group_name": group_name,
        "strategy_flags": list(strategy_flags),
        "delivery_rows": delivery_rows,
        "delivery": delivery_stat,
        "real_exposure": real_stat,
    }


def run(dt: str, limit: Optional[int] = None, tag_ratio_threshold: float = 0.7):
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

        df_tags = _load_post_tags_df(spark, limit=limit).dropDuplicates(["post_id"])
        log.logger.info("[spark] mysql tags dedup by post_id: rows=%s", df_tags.count())

        classify_udf = _build_classify_udf(tag_ratio_threshold)
        extract_udf = _build_extract_post_ids_udf()
        log.logger.info(
            "[spark] tag_ratio_threshold=%s (生活/宗教类标签占比 >= 该值才归入对应类)",
            tag_ratio_threshold,
        )

        df_exposure = _load_exposure_df(doris_helper, dt)

        for group_name, strategy_flags in GROUP_CONFIG:
            df_delivery = _load_delivery_log_df(doris_helper, dt, strategy_flags, limit=limit)
            df_delivered, delivery_rows = _delivery_to_delivered_posts_df(df_delivery, extract_udf)
            summary["stats"].append(
                _stat_for_group(
                    df_delivered,
                    df_exposure,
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

    summary["feature_table_stat"] = _stat_ummah_post_feature_table(limit, tag_ratio_threshold)
    _log_conclusion(summary)


def _parse_args():
    p = argparse.ArgumentParser(description="统计推荐下发日志中帖子分类占比（对照组/实验组）")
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
        default=0.7,
        help="生活/宗教帖判定阈值：该类标签数占帖子标签总数比例需>=该值(0~1)。默认0.7；1.0等价旧规则100%",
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
    run(args.dt, limit=args.limit, tag_ratio_threshold=args.tag_ratio_threshold)
    log.logger.info("done")


if __name__ == "__main__":
    main()
