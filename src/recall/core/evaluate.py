# -*- coding: utf-8 -*-
"""
离线 dwell 召回评估：标准入口为 ``run_metrics(label_df, predictions_df)`` ——
两张表按 user 内连接后计算与 day_recall_dwell_workflow_split_als 一致的指标。

label 表由 ``gen_eval()`` 从 evaluate 配置的行为明细构建（按日缓存于 ``tag_behavior_cache/eval``，无 iteration 版本路径）；
预测表为 ``<user_id, predictions>``，``predictions`` 为有序 ``array<string>``（可由召回落盘的 ``post_list`` 解码）。

命令行（需在 train.yaml 中配置 ``evaluate.recall_routes``）::

    python -m recall.core.evaluate --iteration recall_tag_behavior_tfidf_test --dt 2025-03-01
"""
import argparse
import json
import os
import os.path as osp
import shutil

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

from conf.system import PathConfig
from lib import log
from spark_util import _init_spark
from utils import common_util, date_util
from utils.doris_cfg_util import doris_read_props
from utils.spark_util import DorisHelper
from utils.time_util import timing
from utils.common_util import decompress_from_gzip_base64

from .dwell_offline_evaluate import (
    _cfg_get,
    aggregate_events_to_daily,
    build_label_df_from_aggregated,
    run_offline_dwell_evaluate,
)


def _eval_cache_root():
    return osp.join(PathConfig.DATA_DIR, 'middle', 'tag_behavior_cache', 'eval')


def _eval_assembled_dir(dt: str) -> str:
    return osp.join(_eval_cache_root(), 'assembled', dt)


def read_eval_config(iteration=None, read_common=False):
    """读取 biz_conf/{iteration}/train.yaml 或 conf/common.yaml。"""
    if iteration:
        cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    elif read_common:
        cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
    else:
        raise ValueError('empty iteration and read_common')
    return common_util.read_yml_as_dict(cf_path)


class DwellRecallEvaluate(object):
    """基于 train.yaml 中 evaluate 配置；``gen_eval`` 构建 label，``run_metrics`` 对两表算指标。"""

    PREDICTION_COL = 'predictions'

    def __init__(self, iteration, dt, spark=None, cfg=None):
        self.iteration = iteration
        self.dt = dt
        self.cfg = cfg if cfg is not None else read_eval_config(iteration)
        self.spark = spark if spark is not None else _init_spark()
        _common = read_eval_config(read_common=True)
        self.doris_cfg = doris_read_props(_common)
        self.helper = DorisHelper(self.spark, self.doris_cfg)
        self.db = self.doris_cfg['database']

    def _eval_cfg(self):
        ev = _cfg_get(self.cfg, 'evaluate')
        if not ev:
            raise ValueError('train.yaml 缺少 evaluate 配置块')
        return ev

    def _read_sql_tpl(self, sql_file):
        sql_path = osp.join(PathConfig.SQL_DIR, f'{sql_file}.sql')
        with open(sql_path, 'r', encoding='utf-8') as f:
            return f.read()

    def _load_eval_day_from_doris(self, day, sql_file):
        sql_tpl = self._read_sql_tpl(sql_file)
        sql = sql_tpl.replace('{{dt}}', day)
        wrapped_sql = f"select t.*, '{day}' as sample_dt from ({sql}) t"
        return self.helper.doris_jdbc_read(wrapped_sql, is_table=False, database=self.db, use_port=True)

    @timing
    def load_eval_events_daily_cached(self):
        """按日读写 ``tag_behavior_cache/eval/<yyyy-MM-dd>/``，再 union 全量明细。"""
        ev = self._eval_cfg()
        data_ev = ev.data
        sql_file = data_ev.sql_file
        days = int(data_ev.history_days)
        root = _eval_cache_root()
        os.makedirs(root, exist_ok=True)
        dfs = []
        for i in range(days):
            day = date_util.date_minus(self.dt, i + 1, fmt='%Y-%m-%d')
            day_path = osp.join(root, day)
            if osp.exists(day_path):
                log.logger.info(f'eval events cache exists: {day}, path={day_path}')
                try:
                    df_day = self.spark.read.parquet(day_path)
                except Exception as e:
                    log.logger.warning(f'eval cache invalid, rebuild. day={day}, err={e}')
                    try:
                        shutil.rmtree(day_path)
                    except Exception as e2:
                        log.logger.warning(f'remove invalid eval cache failed: {day_path}, err={e2}')
                    df_day = self._load_eval_day_from_doris(day, sql_file)
                    df_day.write.mode('overwrite').option('compression', 'zstd').parquet(day_path)
                    log.logger.info(f'eval events cached: {day_path}')
            else:
                log.logger.info(f'eval events load from Doris: {day}')
                df_day = self._load_eval_day_from_doris(day, sql_file)
                df_day.write.mode('overwrite').option('compression', 'zstd').parquet(day_path)
                log.logger.info(f'eval events cached: {day_path}')
            dfs.append(df_day)

        if not dfs:
            raise ValueError('eval history_days 为 0 或未加载到任何天')
        out = dfs[0]
        for d in dfs[1:]:
            out = out.unionByName(d, allowMissingColumns=True)
        log.logger.info(f'eval events union done, rows={out.count()}')
        return out

    def _apply_event_filters(self, df):
        ev = self._eval_cfg()
        flt = _cfg_get(ev, 'filter') or {}
        data_ev = ev.data
        cols = data_ev.input_cols
        dwell_c = cols.event_dwell_col

        out = df
        min_sec = float(_cfg_get(flt, 'min_dwell_seconds', 0))
        if min_sec > 0:
            out = out.where(F.col(dwell_c) >= F.lit(min_sec))

        if _cfg_get(flt, 'only_postimage', False):
            out = out.where(F.col('current_page_name') == F.lit('postimage'))
        return out

    def _assembled_paths(self):
        ad = _eval_assembled_dir(self.dt)
        uc = self.cfg.data.input_cols.user_col
        labels_path = osp.join(ad, 'labels.parquet')
        agg_path = osp.join(ad, 'df_raw_uq.parquet')
        return ad, labels_path, agg_path, uc

    @timing
    def gen_eval(self, use_assembled_cache=False):
        """
        构建评估用 label 与用户-item 聚合 dwell（命中时长指标用）。

        流程：按日缓存加载 evaluate 明细 → union → 时长等过滤 → 按日聚合 →
        按 label 窗口与阈值生成 ``label_list``；结果写入 ``tag_behavior_cache/eval/assembled/<dt>/``（无版本号）。

        :param use_assembled_cache: 为 True 且 assembled 目录下已有 parquet 则直接读取
        :return: (label_df[user_col, label_list], df_raw_uq[user_col, item_col, dwell_col])
        """
        ad, labels_path, agg_path, uc = self._assembled_paths()
        if use_assembled_cache and osp.isdir(ad) and osp.isfile(labels_path) and osp.isfile(agg_path):
            log.logger.info(f'gen_eval use assembled cache: {ad}')
            label_df = self.spark.read.parquet(labels_path).select(uc, 'label_list')
            df_raw_uq = self.spark.read.parquet(agg_path)
            return label_df, df_raw_uq

        ev = self._eval_cfg()
        data_ev = ev.data
        cols_ev = data_ev.input_cols
        user_col = cols_ev.user_col
        item_col = cols_ev.item_col
        dwell_ev = cols_ev.event_dwell_col

        data_label = self.cfg.data
        agg_dwell_name = data_label.input_cols.dwell_col
        item_col_label = data_label.input_cols.item_col

        df_events = self.load_eval_events_daily_cached()
        df_events = self._apply_event_filters(df_events)

        df_agg = aggregate_events_to_daily(df_events, user_col, item_col, dwell_ev)
        df_agg = df_agg.withColumnRenamed('total_dwell_s', agg_dwell_name)

        label_df = build_label_df_from_aggregated(df_agg, self.dt, ev.label, data_label.input_cols)

        dwell_col = data_label.input_cols.dwell_col
        df_raw_uq = df_agg.groupBy(user_col, item_col_label).agg(F.sum(F.col(dwell_col)).alias(dwell_col))

        os.makedirs(ad, exist_ok=True)
        label_df.write.mode('overwrite').option('compression', 'zstd').parquet(labels_path)
        df_raw_uq.write.mode('overwrite').option('compression', 'zstd').parquet(agg_path)
        log.logger.info(f'gen_eval assembled saved: {labels_path}, {agg_path}')

        return label_df, df_raw_uq

    def predictions_df_from_recall_parquet(self, recall_df, post_list_col='post_list'):
        """召回落盘 parquet：``post_list`` gzip+json → ``predictions`` 数组（按 score 降序）。"""
        uc = self.cfg.data.input_cols.user_col

        @F.udf(returnType=T.ArrayType(T.StringType()))
        def post_list_to_predictions(c):
            if not c:
                return []
            try:
                d = json.loads(decompress_from_gzip_base64(c))
                return [k for k, _ in sorted(d.items(), key=lambda x: x[1], reverse=True)]
            except Exception:
                return []

        return recall_df.select(uc, post_list_to_predictions(F.col(post_list_col)).alias(self.PREDICTION_COL))

    @timing
    def run_metrics(
        self,
        label_df,
        predictions_df,
        route_name='default',
        prediction_col=None,
        df_raw_for_label=None,
    ):
        """
        标准评估：``label_df`` 含 ``label_list``，``predictions_df`` 含同一 ``user_col`` 与预测序列列
        （默认列名 ``predictions``）。按 user **内连接** 后计算指标。

        :param df_raw_for_label: ``gen_eval`` 产出的 user+item 粒度聚合 dwell；为 None 时跳过命中播放时长等
        :param prediction_col: 预测数组列名，默认 ``predictions``
        """
        ev = self._eval_cfg()
        pred_c = prediction_col or self.PREDICTION_COL
        metrics_ev = ev.metrics

        save_c = _cfg_get(self.cfg, 'save')
        online_lim = None
        if save_c is not None:
            tn = _cfg_get(save_c, 'top_n')
            if tn is not None:
                online_lim = int(tn)

        p, summary = run_offline_dwell_evaluate(
            self.spark,
            self.iteration,
            self.dt,
            self.cfg.data.input_cols,
            metrics_ev,
            label_df,
            predictions_df,
            pred_c,
            str(route_name),
            df_raw_for_label,
            online_list_limit=online_lim,
        )
        return {
            'metric_path': p,
            'summary': summary,
        }


# 旧类名兼容（若外部已引用）
DwellEvaluateOnlyWorkflow = DwellRecallEvaluate


def main(argv=None):
    """命令行：``gen_eval`` + 对 ``recall_routes`` 逐路 ``run_metrics``。"""
    log.init_logger('spark')
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, required=True, help='biz_conf 下配置目录名')
    parser.add_argument('--dt', type=str, required=True, help='评估基准日 yyyy-MM-dd')
    parser.add_argument(
        '--skip_labels',
        action='store_true',
        help='若 tag_behavior_cache/eval/assembled/<dt>/ 已存在则直接读缓存',
    )
    parser.add_argument('--skip_metrics', action='store_true', help='仅执行 gen_eval，不写各路指标')
    args = parser.parse_args(argv)

    ev = DwellRecallEvaluate(args.iteration, args.dt)
    label_df, df_raw_uq = ev.gen_eval(use_assembled_cache=args.skip_labels)

    out = {
        'assembled_labels': osp.join(_eval_assembled_dir(args.dt), 'labels.parquet'),
        'label_df': label_df,
        'df_raw_uq': df_raw_uq,
        'metric_paths': {},
        'summaries': {},
        'combined_metric_path': None,
        'combined_summary': None,
    }

    if args.skip_metrics:
        log.logger.info('skip_metrics=True，结束')
        return out

    routes = _cfg_get(ev._eval_cfg(), 'recall_routes')
    if not routes:
        log.logger.warning('recall_routes 为空，跳过指标')
        return out

    paths = {}
    summaries = {}
    for r in routes:
        name = _cfg_get(r, 'route_name')
        path = _cfg_get(r, 'parquet_path')
        if not name or not path:
            log.logger.warning(f'跳过无效 recall_routes 项: {r}')
            continue
        if not osp.isabs(path):
            path = osp.join(PathConfig.ROOT_DIR, path)
        recall_df = ev.spark.read.parquet(path)
        pred_df = ev.predictions_df_from_recall_parquet(recall_df)
        res = ev.run_metrics(label_df, pred_df, route_name=name, df_raw_for_label=df_raw_uq)
        paths[name] = res['metric_path']
        summaries[name] = res['summary']

    out['metric_paths'] = paths
    out['summaries'] = summaries

    if summaries:
        combined = pd.concat(list(summaries.values()), axis=0, ignore_index=True)
        comb_dir = osp.join(PathConfig.DATA_DIR, 'middle', 'metric')
        os.makedirs(comb_dir, exist_ok=True)
        combined_path = osp.join(
            comb_dir, f'{date_util.current_time()}.{args.iteration}.eval_dt_{args.dt}.dwell_eval_all.xlsx'
        )
        combined.to_excel(combined_path, index=False)
        log.logger.info(f'combined metrics: {combined_path}')
        out['combined_metric_path'] = combined_path
        out['combined_summary'] = combined

    return out


if __name__ == '__main__':
    main()
