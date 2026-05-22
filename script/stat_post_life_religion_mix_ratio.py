#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
统计发布/曝光中帖子分类占比。
- 四类：无记录、生活帖、宗教帖、混合帖（分母=全部行为记录）
- 三类：生活帖、宗教帖、混合帖（分母=有标签记录，不含无记录）

需求说明见：script/宗教帖

数据源：
- Doris：ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
  - post_oper_type=1 发布
  - post_oper_type=2 曝光
- MySQL：muslim_recommend.ummah_post_feature（recommended_tags，逗号分隔）

用法：
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20
  python script/stat_post_life_religion_mix_ratio.py --dt 2026-05-20 --limit 1000
"""

from __future__ import annotations

import argparse
import os
import os.path as osp
import sys
from typing import Any, Dict, FrozenSet, List, Optional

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

# 标签类别（与 script/宗教帖 一致；宗教类末尾在需求文档中被截断，已按常见口径补全「清真寺」「其他」）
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

POST_OPER_PUBLISH = 1
POST_OPER_EXPOSURE = 2
POST_OPER_TYPES = (POST_OPER_PUBLISH, POST_OPER_EXPOSURE)
POST_OPER_LABELS = {POST_OPER_PUBLISH: "发布", POST_OPER_EXPOSURE: "曝光"}


def _parse_tags(recommended_tags: Optional[str]) -> List[str]:
    if recommended_tags is None:
        return []
    s = str(recommended_tags).strip()
    if not s:
        return []
    parts = [t.strip() for t in s.split(",")]
    return [t for t in parts if t]


def classify_post_category(recommended_tags: Optional[str]) -> str:
    """
    帖子归类（仅三类）：
    - 生活帖：标签全非空且全部属于生活类
    - 宗教帖：标签全非空且全部属于宗教类
    - 混合帖：其余有标签情况（含生活+宗教、第三类标签等）
    注：特征表无记录由 join 阶段单独标为「无记录」，不走本函数。
    """
    tags = _parse_tags(recommended_tags)
    if not tags:
        return POST_CATEGORY_MIXED

    has_life = any(t in LIFE_TAGS for t in tags)
    has_religious = any(t in RELIGIOUS_TAGS for t in tags)
    has_other = any(t not in LIFE_TAGS and t not in RELIGIOUS_TAGS for t in tags)

    if has_life and not has_religious and not has_other:
        return POST_CATEGORY_LIFE
    if has_religious and not has_life and not has_other:
        return POST_CATEGORY_RELIGIOUS
    return POST_CATEGORY_MIXED


def _build_classify_udf():
    life_bc = LIFE_TAGS
    religious_bc = RELIGIOUS_TAGS

    def _classify(recommended_tags: Optional[str]) -> str:
        tags = _parse_tags(recommended_tags)
        if not tags:
            return POST_CATEGORY_MIXED
        has_life = any(t in life_bc for t in tags)
        has_religious = any(t in religious_bc for t in tags)
        has_other = any(t not in life_bc and t not in religious_bc for t in tags)
        if has_life and not has_religious and not has_other:
            return POST_CATEGORY_LIFE
        if has_religious and not has_life and not has_other:
            return POST_CATEGORY_RELIGIOUS
        return POST_CATEGORY_MIXED

    return F.udf(_classify, T.StringType())


def _load_post_oper_df(
    spark, doris_helper: DorisHelper, dt: str, oper_type: int, limit: Optional[int] = None
):
    """按 post_oper_type 单独读取，发布与曝光互不混合。"""
    limit_clause = f"\n        LIMIT {int(limit)}" if limit is not None else ""
    oper_label = POST_OPER_LABELS[oper_type]
    sql = f"""
        SELECT
            CAST(post_id AS STRING) AS post_id,
            CAST(user_id AS BIGINT) AS user_id
        FROM ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
        WHERE dt = '{dt}'
          AND post_oper_type = {int(oper_type)}
          AND post_id IS NOT NULL
          AND CAST(post_id AS STRING) <> ''
          AND user_id IS NOT NULL
          AND CAST(user_id AS STRING) <> '-1'{limit_clause}
    """.strip()
    log.logger.info(
        "load post oper from doris, post_oper_type=%s(%s), dt=%s%s",
        oper_type,
        oper_label,
        dt,
        f", limit={limit}" if limit is not None else "",
    )
    return doris_helper.doris_jdbc_read(sql, is_table=False, database=doris_helper.props["database"])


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
    """Spark 任务结束后再输出统计结论（发布、曝光各自独立，占比之和为 100%）。"""
    log.logger.info("")
    log.logger.info("=" * 60)
    log.logger.info("统计结论（Spark 任务已结束）")
    log.logger.info("=" * 60)
    log.logger.info("分区日期 dt=%s, limit=%s", summary["dt"], summary["limit"])

    for stat in summary["stats"]:
        oper_type = stat["oper_type"]
        oper_label = stat["oper_label"]
        record_total = stat["record_total"]
        log.logger.info("")
        log.logger.info("---------- 仅统计 post_oper_type=%s(%s) ----------", oper_type, oper_label)
        if record_total == 0:
            log.logger.info("  无数据")
            continue
        log.logger.info("  行为记录数: %s", record_total)
        log.logger.info("  特征表无记录数: %s", stat["no_tag_rows"])
        _log_ratio(
            f"{oper_label} 【四类】无记录+生活+宗教+混合（post_oper_type={oper_type}）",
            stat["by_cat_4"],
            record_total,
            CATEGORIES_4,
        )
        _log_ratio(
            f"{oper_label} 【三类】仅生活+宗教+混合，不含无记录（post_oper_type={oper_type}）",
            stat["by_cat_3"],
            stat["total_3"],
            CATEGORIES_3,
        )

    log.logger.info("")
    log.logger.info("=" * 60)
    log.logger.info("统计结论输出完毕")
    log.logger.info("=" * 60)


def _count_by_category(df, group_col: str):
    return {r[group_col]: r["count"] for r in df.groupBy(group_col).count().collect()}


def _stat_for_oper_type(df_oper, df_tags, classify_udf, oper_type: int) -> Dict[str, Any]:
    """df_oper 已仅为单一 post_oper_type 的数据。"""
    oper_label = POST_OPER_LABELS[oper_type]

    record_total = df_oper.count()
    log.logger.info(
        "[spark] 仅 post_oper_type=%s(%s), 记录数=%s",
        oper_type,
        oper_label,
        record_total,
    )
    if record_total == 0:
        return {
            "oper_type": oper_type,
            "oper_label": oper_label,
            "record_total": 0,
            "no_tag_rows": 0,
            "total_3": 0,
            "by_cat_4": {},
            "by_cat_3": {},
        }

    # 左关联：特征表无记录单独标「无记录」；有记录再分生活/宗教/混合（每条行为记录单独归类）
    df_joined = (
        df_oper.join(df_tags, on="post_id", how="left")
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
            "[spark] post_oper_type=%s(%s) join 后行数=%s 与原始=%s 不一致，请检查标签表 post_id 是否重复",
            oper_type,
            oper_label,
            joined_total,
            record_total,
        )
        record_total = joined_total

    no_tag_rows = df_joined.filter(F.col("post_category") == POST_CATEGORY_NO_RECORD).count()
    by_cat_4 = _count_by_category(df_joined, "post_category")
    by_cat_3 = {cat: int(by_cat_4.get(cat, 0)) for cat in CATEGORIES_3}
    total_3 = record_total - no_tag_rows
    log.logger.info(
        "[spark] post_oper_type=%s(%s) 分类完成, 无记录=%s, 有标签记录=%s",
        oper_type,
        oper_label,
        no_tag_rows,
        total_3,
    )
    return {
        "oper_type": oper_type,
        "oper_label": oper_label,
        "record_total": record_total,
        "no_tag_rows": no_tag_rows,
        "total_3": total_3,
        "by_cat_4": by_cat_4,
        "by_cat_3": by_cat_3,
    }


def run(dt: str, limit: Optional[int] = None):
    summary: Dict[str, Any] = {"dt": dt, "limit": limit, "stats": []}
    spark = _init_spark()
    try:
        common_cfg = common_util.read_yml_as_dict(osp.join(PathConfig.CONF_DIR, "common.yaml"))
        doris_helper = DorisHelper(spark, doris_read_props(common_cfg))

        df_tags = _load_post_tags_df(spark, limit=limit).dropDuplicates(["post_id"])
        tag_rows = df_tags.count()
        log.logger.info("[spark] mysql tags dedup by post_id: rows=%s", tag_rows)

        classify_udf = _build_classify_udf()
        for oper_type in POST_OPER_TYPES:
            df_oper = _load_post_oper_df(spark, doris_helper, dt, oper_type=oper_type, limit=limit)
            summary["stats"].append(_stat_for_oper_type(df_oper, df_tags, classify_udf, oper_type))

        # 抽样校验 Python 分类与 UDF 一致
        sample = df_tags.limit(5).collect()
        for row in sample:
            py_cat = classify_post_category(row["recommended_tags"])
            log.logger.info(
                "[spark] sample post_id=%s tags=%s -> %s",
                row["post_id"],
                row["recommended_tags"][:80],
                py_cat,
            )
    finally:
        spark.stop()
        log.logger.info("[spark] spark session stopped")

    _log_conclusion(summary)


def _parse_args():
    p = argparse.ArgumentParser(description="统计生活帖/宗教帖/混合帖在发布与曝光中的占比")
    p.add_argument("--dt", required=True, help="分区日期 yyyy-MM-dd")
    p.add_argument(
        "--limit",
        type=int,
        default=None,
        help="demo 模式：Doris 行为表(发布+曝光)与 MySQL 标签表均只读取前 N 行；不指定则查全量",
    )
    return p.parse_args()


def main():
    args = _parse_args()
    log_path = osp.join(PathConfig.LOG_DIR, "stat_post_life_religion_mix_ratio")
    os.makedirs(PathConfig.LOG_DIR, exist_ok=True)
    log.init_logger("script", filename=log_path)
    log.logger.info("start stat_post_life_religion_mix_ratio, dt=%s, limit=%s", args.dt, args.limit)
    log.logger.info("life_tags=%s, religious_tags=%s", len(LIFE_TAGS), len(RELIGIOUS_TAGS))
    if args.limit is not None and args.limit <= 0:
        raise SystemExit("--limit must be a positive integer")
    run(args.dt, limit=args.limit)
    log.logger.info("done")


if __name__ == "__main__":
    main()
