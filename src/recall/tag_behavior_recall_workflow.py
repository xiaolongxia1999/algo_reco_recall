# -*- coding: utf-8 -*-
"""
基于「用户-帖子行为明细」做标签召回打分（用户-标签画像）。

score = tfidf(tag) * time_decay(dt_event) * behavior_weight * behavior_value；
其中 tfidf、时间衰减可在 ``score.multiply_tfidf`` / ``score.multiply_time_decay`` 关闭（对应因子视为 1），便于调参。

- tfidf(tag)：来自 src/recall/core/tag_tfidf_stat.py 产出的 json 字典；可用 ``multiply_tfidf: false`` 关闭乘项
- time_decay：牛顿冷却（半衰期 ``half_life_days`` 可配）；可用 ``multiply_time_decay: false`` 关闭乘项
- behavior_weight：从配置读取（默认都为 1）
- behavior_value：
    - 对 is_* 行为：0/1
    - 对 total_dwell_s：使用 log1p(total_dwell_s) 作为强度（可按需调整）

输出：本地 parquet；可选 ``save.middle_target_table`` 写入 Doris；
离线评估 xlsx 可追加 Doris 中间表按 recall_partition 统计的生效用户数，并钉钉告警（对齐 ``day_recall_dwell_workflow_split_als``）。
"""

from __future__ import annotations

import argparse
import json
import math
import os
import os.path as osp
from typing import Dict, Optional

from pyspark.sql import functions as F
from pyspark.sql import types as T

from conf.system import PathConfig
from lib import log
from utils.alarm_util import gen_alarm
from utils.common_util import compress_to_gzip_base64
from spark_util import _init_spark
from utils import common_util, date_util
from utils.doris_cfg_util import doris_read_props
from utils.spark_util import DorisHelper
from utils.mysql_util import get_mysql_db_connector, to_pandas_with_chunks
from recall.core.dwell_offline_evaluate import _cfg_get
from recall.core.evaluate import DwellRecallEvaluate
from recall.core.recall_postprocess import overwrite_recall_parquet_exclude_labels_then_truncate
from recall.core.tag_tfidf_stat import TagTfidfStat
from recall.day_recall_dwell_workflow_split_als import (
    append_recall_user_stats_to_metric_excel,
    doris_recall_post_list_user_stats_pdf,
    load_and_save,
    log_merged_recall_partition_user_stats,
)


def _parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--iteration", type=str, required=True, help="配置目录名，如 recall_tag_behavior_tfidf")
    p.add_argument("--dt", type=str, required=True, help="任务日期 yyyy-MM-dd")
    return p.parse_args()


def _score_cfg_bool(score_cfg, key: str, default: bool = True) -> bool:
    """解析 train.yaml ``score`` 下的布尔（兼容 true/false 字符串）。"""
    v = _cfg_get(score_cfg, key, default)
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "y", "on"):
        return True
    if s in ("0", "false", "no", "n", "off", ""):
        return False
    return default


class TagBehaviorRecallWorkflow:
    def __init__(self, iteration: str, dt: str):
        self.iteration = iteration
        self.dt = dt
        self.cfg = self._read_config(iteration)
        self.common_cfg = self._read_config(read_common=True)
        self.spark = _init_spark()
        self.doris_cfg = doris_read_props(self.common_cfg)
        self.helper = DorisHelper(self.spark, self.doris_cfg)

    @staticmethod
    def _read_config(iteration=None, read_common=False):
        if iteration:
            cf_path = osp.join(PathConfig.CONF_DIR, "biz_conf", iteration, "train.yaml")
        elif read_common:
            cf_path = osp.join(PathConfig.CONF_DIR, "common.yaml")
        else:
            raise ValueError("empty iteration and read_common")
        return common_util.read_yml_as_dict(cf_path)

    @staticmethod
    def _read_sql(sql_file: str) -> str:
        sql_path = osp.join(PathConfig.SQL_DIR, f"{sql_file}.sql")
        with open(sql_path, "r", encoding="utf-8") as f:
            return f.read()

    @staticmethod
    def _load_tfidf_map(tfidf_json_path: str) -> Dict[str, float]:
        # 支持相对项目根目录的路径（例如 data/middle/tag_tfidf.json）
        p = tfidf_json_path
        if not osp.isabs(p):
            p = osp.join(PathConfig.ROOT_DIR, p)
        with open(p, "r", encoding="utf-8") as f:
            payload = json.load(f)
        m = payload.get("tfidf", payload)
        return {str(k): float(v) for k, v in m.items()}

    def _load_behavior_detail_last_n_days(self):
        data_cfg = self.cfg.data
        days = int(data_cfg.days)
        behavior_sql_file = str(data_cfg.behavior_sql_file)
        sql_tpl = self._read_sql(behavior_sql_file)

        dfs = []
        for i in range(days):
            day = date_util.date_minus(self.dt, i + 1, fmt="%Y-%m-%d")
            # 每天缓存到磁盘：若存在则直接读 parquet；否则执行 SQL 并落盘
            cache_root = osp.join(
                PathConfig.DATA_DIR,
                "middle",
                "tag_behavior_cache",
                self.iteration,
                "behavior_detail",
            )
            os.makedirs(cache_root, exist_ok=True)
            day_cache_path = osp.join(cache_root, f"{day}")

            if osp.exists(day_cache_path):
                log.logger.info(f"behavior detail exists: {day}, start loading... path={day_cache_path}")
                try:
                    df_day = self.spark.read.parquet(day_cache_path)
                except Exception as e:
                    # 缓存目录可能为空/损坏（例如上次写入失败），读取会报 Unable to infer schema
                    log.logger.warning(f"behavior detail cache invalid, will rebuild. day={day}, err={e}")
                    try:
                        import shutil

                        shutil.rmtree(day_cache_path)
                        log.logger.info(f"behavior detail cache removed: {day_cache_path}")
                    except Exception as e2:
                        log.logger.warning(f"remove invalid cache failed: {day_cache_path}, err={e2}")
                    sql = sql_tpl.replace("{{dt}}", day).strip().rstrip(";")
                    df_day = self.helper.doris_jdbc_read(
                        sql, is_table=False, database=self.helper.props["database"], use_port=True
                    ).withColumn("dt", F.lit(day))
                    df_day.write.mode("overwrite").parquet(day_cache_path)
                    log.logger.info(f"behavior detail cached: {day_cache_path}")
            else:
                sql = sql_tpl.replace("{{dt}}", day).strip().rstrip(";")
                df_day = self.helper.doris_jdbc_read(
                    sql, is_table=False, database=self.helper.props["database"], use_port=True
                ).withColumn("dt", F.lit(day))
                df_day.write.mode("overwrite").parquet(day_cache_path)
                log.logger.info(f"behavior detail cached: {day_cache_path}")
                
            log.logger.info(f"behavior detail loaded: {day}")
            dfs.append(df_day)

        if not dfs:
            raise SystemExit("no days loaded")

        df_beh = dfs[0]
        for d in dfs[1:]:
            df_beh = df_beh.unionByName(d, allowMissingColumns=True)
        return df_beh

    def _load_post_tags_mysql(self):
        data_cfg = self.cfg.data
        tags_sql_file = str(data_cfg.tags_sql_file)
        tags_sql = self._read_sql(tags_sql_file)

        log.logger.info(f"load post tags from mysql: sql_file={tags_sql_file}")
        mysql_props = self.common_cfg.mysql
        conn = get_mysql_db_connector(mysql_props.database, **mysql_props)
        try:
            pdf_tags = to_pandas_with_chunks(tags_sql, conn=conn, chunk_size=20000)
        finally:
            try:
                conn.close()
            except Exception:
                pass

        if pdf_tags is None or pdf_tags.shape[0] == 0:
            raise SystemExit("empty mysql tags result")
        if "id" not in pdf_tags.columns or "recommended_tags" not in pdf_tags.columns:
            raise SystemExit(f"tags sql must output id,recommended_tags; got={list(pdf_tags.columns)}")

        log.logger.info(f"mysql tags loaded: rows={pdf_tags.shape[0]}")
        tags = pdf_tags[["id", "recommended_tags"]].values.tolist()
        df_tags = self.spark.sparkContext.parallelize(tags).toDF(["id", "recommended_tags"]).withColumnRenamed("id", "post_id")
        return df_tags

    def _build_tfidf_udf(self):
        data_cfg = self.cfg.data
        tfidf_json = str(data_cfg.tfidf_json)
        # tfidf 按任务 dt 做每日缓存：优先读 dated 文件；不存在才从 MySQL 计算并写入
        p_base = tfidf_json
        if not osp.isabs(p_base):
            p_base = osp.join(PathConfig.ROOT_DIR, p_base)

        if p_base.endswith(".json"):
            p_dated = p_base[:-5] + f".{self.dt}.json"
        else:
            p_dated = p_base + f".{self.dt}.json"

        if not osp.exists(p_dated):
            log.logger.info(f"tfidf json not found, will generate: {p_dated}")
            sql_file = str(getattr(data_cfg, "tags_sql_file", "ummah_post_feature_recommended_tags_full"))
            os.makedirs(osp.dirname(p_dated), exist_ok=True)
            stat = TagTfidfStat(self.spark, sql_file=sql_file, chunk_size=20000)
            out_path = stat.run(output=p_dated)
            log.logger.info(f"tfidf json generated: {out_path}")
        else:
            log.logger.info(f"tfidf json hit cache: {p_dated}")

        tfidf_map = self._load_tfidf_map(p_dated)
        log.logger.info(f"tfidf map loaded: n_tags={len(tfidf_map)} from {p_dated}")
        bc_tfidf = self.spark.sparkContext.broadcast(tfidf_map)

        @F.udf(returnType=T.DoubleType())
        def tfidf_udf(tag: str):
            if tag is None:
                return 0.0
            return float(bc_tfidf.value.get(str(tag), 0.0))

        return tfidf_udf

    def _decay_expr(self, days_ago_col):
        score_cfg = self.cfg.score
        half_life_days = float(score_cfg.half_life_days)
        # 牛顿冷却（单公式）：w(t)=a+(1-a)e^{-kt}
        # 约束：w(0)=1, w(H)=0.5, w(2H)=0.01 -> 解得 a=-24, e^{-kH}=0.98
        # 并做下限截断：w_min=0.01
        a = -24.0
        k = -math.log(0.98) / half_life_days
        w = F.lit(a) + (F.lit(1.0) - F.lit(a)) * F.exp(-F.lit(k) * days_ago_col)
        return F.greatest(F.lit(0.01), w)

    def gen_eval(self, use_assembled_cache: bool = False):
        """按 train.yaml ``evaluate`` 构建 label 与 user-item dwell 聚合（``tag_behavior_cache/eval``）。"""
        return DwellRecallEvaluate(
            self.iteration, self.dt, spark=self.spark, cfg=self.cfg
        ).gen_eval(use_assembled_cache=use_assembled_cache)

    def _maybe_run_evaluate(
        self,
        save_path: str,
        *,
        label_df_cached=None,
        df_raw_uq_cached=None,
    ) -> Optional[str]:
        """若 train.yaml 含 ``evaluate`` 且 ``enabled`` 为真，对本次召回落盘路径做离线指标；返回指标 xlsx 路径。"""
        ev_yaml = _cfg_get(self.cfg, 'evaluate')
        if not ev_yaml:
            return None
        if not bool(_cfg_get(ev_yaml, 'enabled', True)):
            log.logger.info('evaluate.enabled=false，跳过离线评估')
            return None
        route_name = str(save_cfg.recall_partition) if (save_cfg := self.cfg.save) else 'tag_recall'
        log.logger.info(f'offline evaluate start: path={save_path}, route={route_name}')
        evaluator = DwellRecallEvaluate(self.iteration, self.dt, spark=self.spark, cfg=self.cfg)
        if label_df_cached is not None and df_raw_uq_cached is not None:
            label_df, df_raw_uq = label_df_cached, df_raw_uq_cached
        else:
            use_assembled = bool(_cfg_get(ev_yaml, 'skip_labels', False))
            label_df, df_raw_uq = self.gen_eval(use_assembled_cache=use_assembled)
        # 物化后再跑指标：后续同路径 overwrite 会删 part 文件，避免未结束的 scan 仍指向旧路径
        recall_df = self.spark.read.parquet(save_path).cache()
        try:
            _nr = recall_df.count()
            log.logger.info(f'eval recall parquet materialized: rows={_nr}, path={save_path}')
            pred_df = evaluator.predictions_df_from_recall_parquet(recall_df)
            result = evaluator.run_metrics(
                label_df, pred_df, route_name=route_name, df_raw_for_label=df_raw_uq
            )
            summ = result.get('summary')
            log.logger.info(f'========== 离线评估指标 route={route_name} ==========')
            if summ is not None:
                log.logger.info('\n' + summ.to_string())
            else:
                log.logger.warning('未得到评估 summary（请检查 evaluate 配置与召回 parquet schema）')
            mp = result.get('metric_path')
            if mp:
                log.logger.info(f'指标已写入: {mp}')
            return mp
        finally:
            recall_df.unpersist(blocking=True)

    def run(self):
        score_cfg = self.cfg.score
        save_cfg = self.cfg.save
        weights = dict(score_cfg.behavior_weights)
        tag_post_top_k = int(getattr(score_cfg, "tag_post_top_k", 3) or 3)
        top_n = int(getattr(save_cfg, "top_n", 200) or 200)
        mul_tfidf = _score_cfg_bool(score_cfg, "multiply_tfidf", True)
        mul_time_decay = _score_cfg_bool(score_cfg, "multiply_time_decay", True)

        ev_yaml = _cfg_get(self.cfg, 'evaluate')
        eval_on = bool(ev_yaml and _cfg_get(ev_yaml, 'enabled', True))
        label_df = None
        df_raw_uq = None
        if eval_on:
            use_asm = bool(_cfg_get(ev_yaml, 'skip_labels', False))
            label_df, df_raw_uq = self.gen_eval(use_assembled_cache=use_asm)

        log.logger.info(
            f"tag recall workflow start: iteration={self.iteration}, dt={self.dt}, "
            f"days={int(self.cfg.data.days)}, tag_post_top_k={tag_post_top_k}, top_n={top_n}, eval_on={eval_on}, "
            f"multiply_tfidf={mul_tfidf}, multiply_time_decay={mul_time_decay}"
        )
        log.logger.info(f"behavior_weights keys={list(weights.keys())}")

        tfidf_udf = self._build_tfidf_udf()
        log.logger.info("tfidf udf ready")
        df_beh = self._load_behavior_detail_last_n_days()
        log.logger.info(f"behavior detail loaded: rows={df_beh.count()}, users={df_beh.select('user_id').distinct().count()}")
        df_tags = self._load_post_tags_mysql()
        log.logger.info(f"post tags df ready: rows={df_tags.count()}, posts={df_tags.select('post_id').distinct().count()}")

        df = df_beh.join(df_tags, on="post_id", how="inner").select(
            "dt",
            "user_id",
            "post_id",
            "recommended_tags",
            *[c for c in df_beh.columns if c.startswith("is_")],
            "total_dwell_s",
        )

        # 1) 先计算 user-tag 分数（你现在已有的 tag 分布）
        df_ut = (
            df.withColumn("tag", F.explode(F.split(F.coalesce(F.col("recommended_tags"), F.lit("")), ",")))
            .withColumn("tag", F.trim(F.col("tag")))
            .where(F.col("tag") != "")
        )
        log.logger.info(f"user-post exploded tags ready: rows={df_ut.count()}")

        days_ago = F.datediff(F.lit(self.dt), F.col("dt")).cast("double")
        df_ut = df_ut.withColumn("time_decay", self._decay_expr(days_ago))

        dwell_value = F.log1p(F.coalesce(F.col("total_dwell_s").cast("double"), F.lit(0.0)))
        contrib = F.lit(0.0)
        for k, w in weights.items():
            w_lit = F.lit(float(w))
            if k == "total_dwell_s":
                contrib = contrib + w_lit * dwell_value
            else:
                if k in df_ut.columns:
                    contrib = contrib + w_lit * F.coalesce(F.col(k).cast("double"), F.lit(0.0))

        df_ut = df_ut.withColumn("tfidf", tfidf_udf(F.col("tag")))
        tf_part = F.when(F.lit(mul_tfidf), F.col("tfidf")).otherwise(F.lit(1.0))
        decay_part = F.when(F.lit(mul_time_decay), F.col("time_decay")).otherwise(F.lit(1.0))
        df_ut = df_ut.withColumn("score_part", tf_part * decay_part * contrib)
        log.logger.info(
            f"score_part = (tfidf if multiply_tfidf else 1) * (time_decay if multiply_time_decay else 1) * "
            f"behavior_contrib | multiply_tfidf={mul_tfidf}, multiply_time_decay={mul_time_decay}"
        )

        user_tag = df_ut.groupBy("user_id", "tag").agg(F.sum(F.col("score_part")).alias("tag_score"))
        log.logger.info(f"user-tag profile ready: rows={user_tag.count()}, users={user_tag.select('user_id').distinct().count()}")

        # 2) 构建 tag -> topK posts（从 post_feature 里按 post_score、u_time 近似排序）
        #    注：这里复用 df_tags(来自 mysql sql)，但它目前只包含 post_id/recommended_tags；
        #        因此直接用 df_tags 做倒排时无法排序。为了不改 SQL 产出，我们按 post_id 做稳定排序兜底。
        #        建议后续把 ummah_post_feature 的 post_score/u_time 也在 tags_sql_file 里带出来。
        post_tag = (
            df_tags.select("post_id", "recommended_tags")
            .withColumn("tag", F.explode(F.split(F.coalesce(F.col("recommended_tags"), F.lit("")), ",")))
            .withColumn("tag", F.trim(F.col("tag")))
            .where(F.col("tag") != "")
            .select("tag", "post_id")
            .dropDuplicates(["tag", "post_id"])
        )
        log.logger.info(f"post-tag inverted index ready: rows={post_tag.count()}, tags={post_tag.select('tag').distinct().count()}")

        from pyspark.sql.window import Window

        w = Window.partitionBy("tag").orderBy(F.asc("post_id"))
        post_topk = post_tag.withColumn("rn", F.row_number().over(w)).where(F.col("rn") <= F.lit(tag_post_top_k)).drop("rn")
        log.logger.info(f"post_topk ready: rows={post_topk.count()}, tag_post_top_k={tag_post_top_k}")

        # 3) 按 tag join：user-post 得分 = sum(命中 tag 的 tag_score)
        user_post = (
            user_tag.join(post_topk, on="tag", how="inner")
            .groupBy("user_id", "post_id")
            .agg(F.sum(F.col("tag_score")).alias("score"))
        )
        log.logger.info(f"user-post scored ready: rows={user_post.count()}")

        # 4) 每用户按 score 排序；开启离线评估时不在此截断 top_n（先保留全量候选，评估后再按 label 剔除并截断）
        w2 = Window.partitionBy("user_id").orderBy(F.desc("score"))
        user_post_ranked = user_post.withColumn("rank", F.row_number().over(w2))
        if not eval_on:
            user_post_ranked = user_post_ranked.where(F.col("rank") <= F.lit(top_n))
        log.logger.info(
            f"user-post ranked ready: rows={user_post_ranked.count()}, "
            f"pre_trunc_top_n={None if eval_on else top_n}"
        )

        df_list = user_post_ranked.groupBy("user_id").agg(
            F.collect_list(F.struct(F.col("post_id"), F.col("score"))).alias("items")
        )

        @F.udf(returnType=T.StringType())
        def to_post_list(items):
            if items is None:
                return None
            # items: list of Row(post_id=..., score=...)
            pairs = [(str(x[0]), float(x[1])) for x in items if x[0] is not None]
            pairs.sort(key=lambda x: x[1], reverse=True)
            # 保留两位小数，避免存储过大
            m = {k: round(v, 2) for k, v in pairs}
            return compress_to_gzip_base64(json.dumps(m, ensure_ascii=False))

        df_res = df_list.withColumn("post_list", to_post_list(F.col("items"))).drop("items")
        df_res = df_res.withColumn("recall_partition", F.lit(str(save_cfg.recall_partition)))
        df_res = df_res.withColumn("dt", F.lit(self.dt))
        for c in ["create_time", "update_time"]:
            df_res = df_res.withColumn(c, F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

        out_dir = str(save_cfg.out_dir)
        if not osp.isabs(out_dir):
            out_dir = osp.join(PathConfig.ROOT_DIR, out_dir)
        save_path = osp.join(out_dir, self.iteration, self.dt)
        os.makedirs(save_path, exist_ok=True)
        df_res.write.mode("overwrite").parquet(save_path)
        log.logger.info(f"saved tag->post recall: {save_path}, rows={df_res.count()}")

        metric_path = self._maybe_run_evaluate(
            save_path,
            label_df_cached=label_df if eval_on else None,
            df_raw_uq_cached=df_raw_uq if eval_on else None,
        )
        user_col = str(self.cfg.data.input_cols.user_col)
        if eval_on and label_df is not None:
            overwrite_recall_parquet_exclude_labels_then_truncate(
                self.spark, save_path, label_df, user_col, top_n
            )

        doris_stream_load_done = False

        ## todo:保存，后续再放开
        # if save_cfg and _cfg_get(save_cfg, 'middle_target_table'):
        #     log_merged_recall_partition_user_stats(self.spark, save_path, user_col)
        #     log.logger.info('start write Doris (stream load)...')
        #     load_and_save(self.iteration, self.dt, self.spark, save_path)
        #     doris_stream_load_done = True
        #     log.logger.info('write Doris done!')
        # elif save_cfg and not _cfg_get(save_cfg, 'middle_target_table'):
        #     log.logger.warning('未配置 save.middle_target_table，跳过 Doris 写入')

        if metric_path and doris_stream_load_done:
            user_stats_pdf = doris_recall_post_list_user_stats_pdf(self.spark, self.dt, user_col)
            append_recall_user_stats_to_metric_excel(metric_path, user_stats_pdf)

        if metric_path:
            gen_alarm(metric_path, ['recall'], iteration=self.iteration)


if __name__ == "__main__":
    log.init_logger("spark")
    args = _parse_args()
    try:
        wf = TagBehaviorRecallWorkflow(args.iteration, args.dt)
        wf.run()
    except Exception as e:
        log.logger.error(e)
        gen_alarm(None, ['recall'], iteration=args.iteration)

