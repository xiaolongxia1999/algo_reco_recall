# -*- coding: utf-8 -*-
"""
基于用户-item 停留时长的离线召回流程（与 day_recall_dwell_workflow 类似），区别：

- 配置 ``route`` 下**每个子键**为一路独立召回；每路须设置 ``type: ucf`` 或 ``type: icf``。
- 每路子字典内须有 **`als`**：该路 ALS 训练参数（``rank`` / ``max_iter`` / ``reg_param`` / ``test_ratio`` /
  ``cold_start_strategy`` 等，与原先顶层 ``als`` 相同）；可选 ``matrix.rating_preprocess``。
- 每路单独构建评分矩阵、单独训练 ALS、向量落盘命名空间含 route 子键，互不覆盖。
- **ICF 仅 ANN 向量化建邻居**：FAISS 的 ``top_n`` 需覆盖「最稀疏用户」的 per-user 需要（
  见 ``recall.route.icf`` 中按每用户 `n_anchor` 动态截取 ``k=ceil(配置 top_n*配置 recent_n / n_anchor)``），
  本流程里将 item–item 邻居数抬到 ``max(配置 top_n, ceil(…/全表 min(...)) )`` 并**向上取整**（
  受 ``DWELL_SPLIT_ANN_TOP_N_CAP`` 上界，默认 10000）；**UCF 仍用配置中的 ann_search.top_n 不变**。

train.yaml 示例::

    route:
      my_ucf:
        type: ucf
        name: dwell_ucf
        exclude_behavior_history_from_output: false  # true 时 ucf/icf 内去行为历史并写 recalled
        ann_search: { top_n: 10 }
        limit: 100
        als:
          rank: 16
          max_iter: 10
          reg_param: 0.01
          test_ratio: 0.0
          cold_start_strategy: "drop"
          matrix: {}
      my_icf:
        type: icf
        name: dwell_icf
        ann_search: { top_n: 50 }
        limit: 100
        recent_n: 50
        als:
          rank: 32
          max_iter: 10
          reg_param: 0.01
          test_ratio: 0.0
          cold_start_strategy: "drop"
          matrix: {}

命令行::

    python -m recall.day_recall_dwell_workflow_split_als --iteration recall_dwell_als_split --dt 2025-03-01

默认流程：各路召回剔除 label 并截断后，先合并写 Parquet 与 Doris（``load_and_save``，列由 ``save.output_cols``
决定，不含中间列 ``recalled``），成功后即发钉钉「入库」通知（与评估完成后的 ``gen_alarm`` 独立）；再将
``label_df``、``df_raw_for_label`` 落盘到 ``tmp/dwell_split_eval_ckpt/`` 并 ``stop()`` 重建 SparkSession，
最后对**各路原始 recall parquet** 做离线评估（指标优先用 ``recalled``，与入库 ``post_list`` 语义分离）。
关闭重启：环境变量 ``DWELL_SPLIT_RESTART_BEFORE_EVALUATE=0``。

缓解 evaluate 阶段 ``ArrowPythonRunner`` / GC overhead OOM：已设置 ``spark.sql.execution.arrow.maxRecordsPerBatch``
（默认 256，可用环境变量 ``DWELL_SPLIT_ARROW_MAX_RECORDS_PER_BATCH`` 覆盖）；仍不足时需调大 driver/executor 内存、
或把 ``post_list`` 解析从 Python UDF 改为 JVM 侧实现。``load_and_save`` 入库条数以 Polars 写 CSV 前的行数为准，
避免再对含大 ``post_list`` 的 Spark DataFrame 做一次 ``count()`` 全表扫描。

各路可在 ``route.<子键>`` 下配置 ``exclude_behavior_history_from_output: true``（默认 ``false`` 兼容旧 iteration）：
为真时由 ``ucf``/``icf`` 在列 ``raw_recall_col``（默认 ``recalled``）写入**未去行为历史**的完整排序召回，
``post_list`` 则从该结果中去掉用户在训练行为里的物品（保持分数降序相对顺序）再按 ``limit`` 截断；为假时
逻辑与旧版一致（可由后续 ``overwrite_recall_parquet_exclude_labels_then_truncate`` 再按 label 处理）。
**合并 / ``load_and_save`` 仅写 ``save.output_cols``**，不要把 ``recalled`` 配进 yaml。离线 ``evaluate`` 优先用
``recalled`` 算主指标，``平均召回物品数`` 等仍按 ``post_list``。可用 ``DWELL_SPLIT_EVAL_RECALL_REPARTITION``
减轻评估阶段 Arrow/GC OOM。

写 Parquet 若仍 ``Java heap space``：可调 ``DWELL_SPLIT_RECALL_WRITE_PARTITIONS``（默认 512，<=0 关闭
repartition）、``DWELL_SPLIT_PARQUET_BLOCK_MB``（默认 32，Parquet block 大小 MB），并适当增大 executor 内存。
"""
import argparse
import gc
import json
import math
import os
import os.path as osp
import time

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from conf.system import PathConfig
from lib import log
from recall.core import metric
from recall.core.als import als_implicit_params_from_cfg, get_user_item_embedding
from recall.core.recall_postprocess import (
    online_served_recall_list_size_udf,
    overwrite_recall_parquet_exclude_labels_then_truncate,
)
from recall.core.matrix_rating_preprocess import MatrixRatingPreprocessor
from recall.core.ann_search import distribute_ann_search_faiss
from recall.route.ucf import ucf
from recall.route.icf import icf
from spark_util import _init_spark
from utils import common_util, date_util
from utils.alarm_util import (
    AVG_RECALL_ITEM_COUNT_NAME,
    gen_alarm,
    gen_doris_stream_load_preflight_alarm,
    USER_EFFECTIVE_METRIC_NAME,
)
from utils.common_util import decompress_from_gzip_base64
from utils.doris_cfg_util import doris_read_props, doris_write_props
from utils.spark_util import DorisHelper
from utils.time_util import timing


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, required=True, help='biz_conf 下配置目录名，如 recall_dwell_als_split')
    parser.add_argument('--dt', type=str, required=True, help='任务日期，格式 yyyy-MM-dd')
    return parser.parse_args()


def _cfg_get(d, key, default=None):
    if d is None:
        return default
    if hasattr(d, 'get'):
        return d.get(key, default)
    return default


def _cfg_bool(d, key, default=False):
    """解析 train.yaml 中的布尔（兼容 true/false 字符串）。"""
    v = _cfg_get(d, key, default)
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    s = str(v).strip().lower()
    if s in ('1', 'true', 'yes', 'y', 'on'):
        return True
    if s in ('0', 'false', 'no', 'n', 'off', ''):
        return False
    return default


def _icf_faiss_k_bound_from_behavior(
    config_top_n,
    reference_recent_n,
    df_behavior,
    behave_col,
    ann_top_n_cap=10000,
):
    """
    仅 ICF 的 FAISS 阶段：在 ``icf()`` 里每条边按用户 *各自* 的 n_anchor 取
    ``k=ceil(config_top_n*reference_recent_n/n_anchor)`` 条 item 邻居。FAISS 只能产一份全局
    K 邻居/物品，K 需 ``>=`` 最稀疏用户所需。这里用全表
    ``min( reference_recent_n, 每用户行为长 )`` 的**最小值** m 计算::

        K = max(config_top_n, ceil(config_top_n * reference_recent_n / max(1, m)))

    Returns
    -------
    tuple[int, int]
        (FAISS 的 top_n, 全表 min_eff，便于日志)
    """
    t0 = int(config_top_n)
    r0 = int(reference_recent_n)
    if t0 <= 0 or r0 <= 0:
        return t0, 0
    n = (
        df_behavior.select(
            F.least(F.lit(r0), F.size(F.col(behave_col)).cast('int')).alias('eff_n')
        )
        .agg(F.min('eff_n').alias('m'))
        .first()
    )
    if n is None or n['m'] is None:
        return t0, 0
    min_eff = int(n['m'])
    if min_eff >= r0:
        return t0, min_eff
    den = max(1, min_eff)
    dyn = int(math.ceil(float(t0 * r0) / float(den)))
    out = max(t0, dyn)
    if ann_top_n_cap is not None and int(ann_top_n_cap) > 0:
        out = min(out, int(ann_top_n_cap))
    return out, min_eff


def _safe_route_cache_token(route_key):
    """用于本地缓存目录与 vector_namespace，避免路径非法字符。"""
    s = str(route_key).strip()
    for c in ('/', '\\', ' ', ':'):
        s = s.replace(c, '_')
    return s or 'route'


def _route_entries(route_cfg):
    """解析 route：[(route_key, 'ucf'|'icf', route_val), ...]，保持 YAML 中键顺序。"""
    if not route_cfg:
        return []
    out = []
    try:
        items = list(route_cfg.items())
    except Exception:
        return []
    for route_key, route_val in items:
        if route_val is None:
            continue
        t_raw = _cfg_get(route_val, 'type') or _cfg_get(route_val, 'recall_type')
        t = (t_raw or '').strip().lower() if isinstance(t_raw, str) else ''
        if t not in ('ucf', 'icf'):
            log.logger.warning(f'route「{route_key}」缺少有效 type（ucf|icf），跳过')
            continue
        out.append((route_key, t, route_val))
    return out


# Doris 召回结果表：中间 txt 表与正式表（告警与指标 xlsx 仅使用正式表按 recall_partition 的生效用户数）
DORIS_RECALL_POST_LIST_TXT = 'muslim.ai_muslim.ai_muslim_algo_rec_recall_post_list_txt'
DORIS_RECALL_POST_LIST = 'ai_muslim.ai_muslim_algo_rec_recall_post_list'


def _read_workflow_config(iteration=None, read_common=False):
    if iteration:
        cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    elif read_common:
        cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
    else:
        raise ValueError('empty iteration and read_common value')
    return common_util.read_yml_as_dict(cf_path)


def doris_recall_post_list_user_stats_pdf(spark, dt, user_col):
    """
    按 dt 查询 Doris：两张表均按 recall_partition 统计去重用户数并打日志；
    仅正式表 ai_muslim.ai_muslim_algo_rec_recall_post_list 的结果写入指标 xlsx（与各路 recall_partition 对齐）。
    """
    common_cfg = _read_workflow_config(read_common=True)
    doris_cfg = doris_write_props(common_cfg)   # 入库的2张表用doris写账号,前者还未开
    # doris_cfg = doris_read_props(common_cfg)
    helper = DorisHelper(spark, doris_cfg)
    db = doris_cfg['database']
    dt_lit = str(dt).replace("'", "''")
    uid = str(user_col).replace('`', '')
    main_rows = []

    for tbl, desc in (
        (DORIS_RECALL_POST_LIST_TXT, 'Doris 中间表(txt)'),
        (DORIS_RECALL_POST_LIST, 'Doris 正式表'),
    ):
        sql_grp = (
            f'SELECT recall_partition, COUNT(DISTINCT `{uid}`) AS user_cnt '
            f'FROM {tbl} WHERE dt = \'{dt_lit}\' '
            f'GROUP BY recall_partition ORDER BY recall_partition'
        )
        df_grp = helper.doris_jdbc_read(sql_grp, is_table=False, database=db, use_port=True)
        rows = df_grp.collect()
        log.logger.info(f'{desc} 按 recall_partition 统计去重用户数, dt={dt}, table={tbl}')
        for r in rows:
            log.logger.info(
                f"  recall_partition={r['recall_partition']}, user_cnt={r['user_cnt']}"
            )

        sql_tot = (
            f'SELECT COUNT(DISTINCT `{uid}`) AS user_cnt FROM {tbl} WHERE dt = \'{dt_lit}\''
        )
        df_tot = helper.doris_jdbc_read(sql_tot, is_table=False, database=db, use_port=True)
        one = df_tot.first()
        total_cnt = int(one['user_cnt']) if one is not None and one['user_cnt'] is not None else 0
        log.logger.info(f'{desc} 当日全表去重用户总数: {total_cnt}')

        if tbl == DORIS_RECALL_POST_LIST_TXT:
            main_rows = rows

    records = [
        {
            'route': str(r['recall_partition']),
            'name': USER_EFFECTIVE_METRIC_NAME,
            'metric(%)': str(int(r['user_cnt'])),
        }
        for r in main_rows
    ]
    return pd.DataFrame(records)


def append_recall_user_stats_to_metric_excel(metric_path, user_stats_pdf):
    """将生效用户数指标追加到评估 xlsx；若已存在同名指标行则先删除再写入，避免重复跑任务叠行。"""
    if user_stats_pdf is None or user_stats_pdf.empty:
        return
    exist = pd.read_excel(metric_path)
    exist = exist[exist['name'] != USER_EFFECTIVE_METRIC_NAME]
    merged = pd.concat([exist, user_stats_pdf], ignore_index=True)
    merged.to_excel(metric_path, index=False)


def log_merged_recall_partition_user_stats(spark, merged_path, user_col):
    """对 merge 后的 parquet 按 recall_partition 分组，统计行数与 user 去重数。"""
    df = spark.read.parquet(merged_path)
    stats = (
        df.groupBy('recall_partition')
        .agg(
            F.count(F.lit(1)).alias('row_cnt'),
            F.countDistinct(F.col(user_col)).alias('user_id_distinct'),
        )
        .orderBy('recall_partition')
    )

    rs = stats.collect()
    log.logger.info(f'merged recall_partition user stats, path={merged_path}')
    for row in rs:
        log.logger.info(
            f"recall_partition={row['recall_partition']}, row_cnt={row['row_cnt']}, "
            f"user_id_distinct={row['user_id_distinct']}"
        )
    tot = df.agg(
        F.count(F.lit(1)).alias('row_cnt'),
        F.countDistinct(F.col(user_col)).alias('user_id_distinct'),
    ).first()
    log.logger.info(
        f'merged total: row_cnt={tot["row_cnt"]}, user_id_distinct={tot["user_id_distinct"]}'
    )


def merge_recall_routes(result_paths, cols, spark, merged_save_path, write_partitions=None):
    """多路召回 parquet union 后写入 merged_save_path（与 day_recall_workflow.merge_recall_routes 一致，可指定输出目录）。"""
    df_recall_list = []
    for path in result_paths:
        df = spark.read.parquet(path).select(cols)
        df_recall_list.append(df)
    if len(df_recall_list) == 0:
        raise ValueError(f'empty result, currently {len(df_recall_list)} recall routes')
    df_recall = df_recall_list[0]
    for df in df_recall_list[1:]:
        df_recall = df_recall.union(df)
    if write_partitions is not None and int(write_partitions) > 0:
        n = int(write_partitions)
        log.logger.info(f'merge_recall_routes: repartition({n}) before parquet write')
        df_recall = df_recall.repartition(n)
    os.makedirs(osp.dirname(merged_save_path), exist_ok=True)
    df_recall.write.mode('overwrite').parquet(merged_save_path)
    return merged_save_path


@timing
def load_and_save(iteration, dt, spark, merged_parquet_path):
    """
    合并结果写入 Doris（逻辑对齐 day_recall_workflow.load_and_save）。

    Returns
    -------
    dict | None
        未配置入库表时返回 None；否则返回
        ``{'ok': bool, 'rows': int|None, 'table': str, 'error': str|None}``。
    """
    cfg = DwellRecallWorkflowSplitAls._read_config(iteration)
    save_cfg = cfg.get('save')
    if not save_cfg or not save_cfg.get('middle_target_table'):
        log.logger.warning('cfg.save.middle_target_table 未配置，跳过 Doris 写入')
        return None
    to = save_cfg.middle_target_table
    output_cols = list(save_cfg.output_cols)
    partition_col = save_cfg.partition_col

    merged1_path = osp.join(osp.dirname(merged_parquet_path), 'merged1')
    try:
        df = spark.read.parquet(merged_parquet_path)
        wp = DwellRecallWorkflowSplitAls.recall_parquet_write_partitions()
        if wp is not None and wp > 0:
            log.logger.info(f'load_and_save: repartition({wp}) before merged1 parquet write')
            df = df.repartition(wp)
        df.write.mode('overwrite').option('compression', 'zstd').parquet(merged1_path)
        log.logger.info(f'save merge data at: {merged1_path}')

        common_cfg = DwellRecallWorkflowSplitAls._read_config(read_common=True)
        write_props = doris_write_props(common_cfg)
        helper = DorisHelper(spark, write_props)
        df = spark.read.parquet(merged1_path)
        df = df.withColumn(partition_col, F.lit(dt))
        df1 = df.select(output_cols + [partition_col])
        n = helper.doris_write_stream_load(df1, dt, to)
        log.logger.info(f'save table succeed! insert {n} rows')
        return {'ok': True, 'rows': int(n), 'table': str(to), 'error': None}
    except Exception as e:
        log.logger.exception(f'Doris stream load 失败: {e}')
        return {'ok': False, 'rows': None, 'table': str(to), 'error': str(e)}


class DwellRecallWorkflowSplitAls(object):
    def __init__(self, iteration, dt):
        self.iteration = iteration
        self.dt = dt
        self.cfg = self._read_config(iteration)
        self.spark = _init_spark()
        self._configure_spark_parquet_for_recall_read()
        self._configure_spark_parquet_heavy_string_write()
        _common = self._read_config(read_common=True)
        self.doris_cfg = doris_read_props(_common)
        self.helper = DorisHelper(self.spark, self.doris_cfg)
        self.db = self.doris_cfg['database']

    def _configure_spark_parquet_for_recall_read(self):
        """读含大 post_list 的召回 Parquet 时降低向量化 batch、关闭 vectorized reader，减轻 executor OOM。"""
        self.spark.conf.set('spark.sql.parquet.columnarReaderBatchSize', '8')
        self.spark.conf.set('spark.sql.parquet.enableVectorizedReader', 'false')
        log.logger.info(
            'Parquet 读召回结果: columnarReaderBatchSize=8, enableVectorizedReader=false '
            '(缓解大 post_list 向量化 reader 连续内存申请失败 / OOM)'
        )

    def _configure_spark_parquet_heavy_string_write(self):
        """
        写含超大字符串列的 Parquet 时降低单块大小，减轻 ColumnChunkPageWriter / ByteArrayOutputStream 的 JVM heap OOM。
        块大小可用环境变量 DWELL_SPLIT_PARQUET_BLOCK_MB 覆盖（默认 32，单位 MB，建议 16~64）。
        """
        raw = os.environ.get('DWELL_SPLIT_PARQUET_BLOCK_MB', '32').strip()
        try:
            mb = int(raw)
        except ValueError:
            mb = 32
        mb = max(8, min(mb, 256))
        blk = str(mb * 1024 * 1024)
        self.spark.conf.set('spark.hadoop.parquet.block.size', blk)
        log.logger.info(
            f'Parquet 写大列: spark.hadoop.parquet.block.size={blk} ({mb}MB), '
            f'可用 DWELL_SPLIT_PARQUET_BLOCK_MB 覆盖'
        )

    @staticmethod
    def recall_parquet_write_partitions():
        """
        召回相关 Parquet 写盘前的 repartition 分区数；默认 512，<=0 表示不 repartition。
        环境变量 DWELL_SPLIT_RECALL_WRITE_PARTITIONS 可覆盖（缓解写 Parquet 时 Java heap space）。
        """
        v = os.environ.get('DWELL_SPLIT_RECALL_WRITE_PARTITIONS', '512').strip()
        try:
            n = int(v)
        except ValueError:
            n = 512
        if n <= 0:
            return None
        return n

    def _configure_spark_before_evaluate(self):
        """evaluate 中 Python UDF / toPandas 走 Arrow 时缩小批次，减轻 ArrowPythonRunner 与 GC overhead OOM。"""
        batch = os.environ.get('DWELL_SPLIT_ARROW_MAX_RECORDS_PER_BATCH', '256').strip()
        if not batch:
            batch = '256'
        self.spark.conf.set('spark.sql.execution.arrow.maxRecordsPerBatch', batch)
        log.logger.info(
            f'evaluate 前: spark.sql.execution.arrow.maxRecordsPerBatch={batch} '
            f'(可用 DWELL_SPLIT_ARROW_MAX_RECORDS_PER_BATCH 覆盖)'
        )

    def _restart_spark_session(self):
        """释放训练阶段 Spark 堆与缓存，重建 Session（Hive、Doris helper 同步重建）。"""
        log.logger.info('停止当前 SparkSession 以释放 JVM 堆，随后重建 Session…')
        try:
            try:
                self.spark.catalog.clearCache()
            except Exception:
                pass
            self.spark.stop()
        finally:
            gc.collect()
        self.spark = _init_spark()
        self._configure_spark_parquet_for_recall_read()
        self._configure_spark_parquet_heavy_string_write()
        self.helper = DorisHelper(self.spark, self.doris_cfg)

    @staticmethod
    def restart_before_each_route():
        """
        每次执行一条召回 route 前是否重启 SparkSession（默认开启）。
        用于隔离各路 ALS/ANN/召回过程产生的 JVM 堆与 executor 内存占用，避免多路累积 OOM。

        环境变量：
        - DWELL_SPLIT_RESTART_BEFORE_EACH_ROUTE=0 关闭（兼容旧行为）
        """
        v = os.environ.get('DWELL_SPLIT_RESTART_BEFORE_EACH_ROUTE', '1').strip().lower()
        return v not in ('0', 'false', 'no', 'off')

    @staticmethod
    def _read_config(iteration=None, read_common=False):
        if iteration:
            cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
        elif read_common:
            cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
        else:
            raise ValueError('empty iteration and read_common')
        return common_util.read_yml_as_dict(cf_path)

    def _read_sql_tpl(self):
        data_cfg = self.cfg.data
        sql_file = data_cfg.sql_file
        sql_path = osp.join(PathConfig.SQL_DIR, f'{sql_file}.sql')
        with open(sql_path, 'r', encoding='utf-8') as f:
            return f.read()

    def _load_one_day(self, day):
        sql_tpl = self._read_sql_tpl()
        sql = sql_tpl.replace('{{dt}}', day)
        # 保留样本日期用于近N天评估
        wrapped_sql = f"select t.*, '{day}' as sample_dt from ({sql}) t"
        return self.helper.doris_jdbc_read(wrapped_sql, is_table=False, database=self.db, use_port=True)

    def load_data(self):
        days = int(self.cfg.data.sample_days)
        dfs = []
        for i in range(days):
            day = date_util.date_minus(self.dt, i + 1, fmt='%Y-%m-%d')
            log.logger.info(f'load dwell data day={day} ({i+1}/{days})')
            dfs.append(self._load_one_day(day))
        df = dfs[0]
        for d in dfs[1:]:
            df = df.union(d)
        log.logger.info(f'load done, rows={df.count()}')
        return df

    def sample_data(self, df):
        min_item_dwell_seconds = float(self.cfg.data.min_item_dwell_seconds)
        min_s = int(min_item_dwell_seconds)
        item_col = self.cfg.data.input_cols.item_col
        dwell_col = self.cfg.data.input_cols.dwell_col

        item_keep = df.groupBy(item_col).agg(F.sum(F.col(dwell_col)).alias('item_total_dwell_s')) \
            .where(F.col('item_total_dwell_s') >= min_s) \
            .select(item_col)
        out = df.join(item_keep, on=item_col, how='inner')
        log.logger.info(f'sample done(min_item_dwell_seconds={min_item_dwell_seconds}), rows={out.count()}')
        return out

    def build_rating_matrix(self, df, als_cfg):
        user_col = self.cfg.data.input_cols.user_col
        item_col = self.cfg.data.input_cols.item_col
        dwell_col = self.cfg.data.input_cols.dwell_col

        # 聚合：total_dwell_s；rating 默认= total_dwell_s，可通过该路 als.matrix.rating_preprocess 指定预处理
        matrix_cfg = _cfg_get(als_cfg, 'matrix') or {}
        rating_preprocess = matrix_cfg.get('rating_preprocess')
        if isinstance(rating_preprocess, str) and not rating_preprocess.strip():
            rating_preprocess = None
        rating_expr = MatrixRatingPreprocessor.apply(rating_preprocess, 'total_dwell_s')
        log.logger.info(f'build_rating_matrix: rating_preprocess={rating_preprocess!r}')

        df_ratings = df.groupBy(user_col, item_col).agg(
            F.sum(F.col(dwell_col)).alias('total_dwell_s'),
            F.max(F.col('sample_dt')).alias('last_dt')
        ).withColumn('rating', rating_expr)
        return df_ratings

    @staticmethod
    def _build_user_history(df, user_col, item_col, rating_col, time_col):
        return df.groupby(user_col).agg(
            F.collect_list(F.col(item_col)).alias('item_list'),
            F.collect_list(F.col(rating_col)).alias('rating_list'),
            F.collect_list(F.col(time_col)).alias('time_list'),
        )

    def _build_label_df(self, df_sampled):
        eval_cfg = self.cfg.evaluate
        user_col = self.cfg.data.input_cols.user_col
        item_col = self.cfg.data.input_cols.item_col
        dwell_col = self.cfg.data.input_cols.dwell_col
        label_days = int(eval_cfg.label_days)
        label_min_sec = float(eval_cfg.label_min_dwell_seconds)
        min_s = int(label_min_sec)

        start = date_util.date_minus(self.dt, label_days, fmt='%Y-%m-%d')
        end = date_util.date_minus(self.dt, 1, fmt='%Y-%m-%d')

        # label: 近N天内播放/点击且总时长超过阈值，按时间降序
        # 当前数据集来自停留时长聚合，点击可由 page_visit_cnt>0 近似（若该列存在）
        cond = (
            (F.col('sample_dt') >= F.lit(start)) &
            (F.col('sample_dt') <= F.lit(end)) &
            (F.col(dwell_col) >= F.lit(min_s))
        )
        if 'page_visit_cnt' in df_sampled.columns:
            cond = cond & (F.col('page_visit_cnt') > 0)

        time_col = 'event_time' if 'event_time' in df_sampled.columns else 'sample_dt'
        label_df = df_sampled.where(cond).select(user_col, item_col, time_col)

        # 每用户按时间降序去重 item
        w = Window.partitionBy(user_col, item_col).orderBy(F.col(time_col).desc())
        w = F.row_number().over(w)
        label_df = label_df.withColumn('rn', w).where('rn=1').drop('rn')
        label_df = label_df.groupby(user_col).agg(
            F.sort_array(F.collect_list(F.struct(F.col(time_col).alias('ts'), F.col(item_col).alias('item'))), asc=False).alias('arr')
        ).withColumn(
            'label_list', F.expr("transform(arr, x -> x.item)")
        ).select(user_col, 'label_list')
        return label_df

    @timing
    def evaluate(
        self,
        recall_path,
        route_name,
        label_df=None,
        sample_items_df=None,
        sample_item_cnt=None,
        online_list_limit=None,
    ):
        user_col = self.cfg.data.input_cols.user_col
        top_ks = list(self.cfg.evaluate.top_ks)

        if label_df is None:
            label_df = self._build_label_df(self.df_sampled_for_label)

        rp = self.spark.read.parquet(recall_path)
        has_recalled = 'recalled' in rp.columns
        if has_recalled:
            recall_df = rp.select(user_col, 'post_list', 'recalled')
        else:
            recall_df = rp.select(user_col, 'post_list')
            log.logger.warning(
                'evaluate: 召回 parquet 无中间列 recalled，指标中的 recall_list 退化为 post_list（与入库列一致）'
            )

        _ev_rp = os.environ.get('DWELL_SPLIT_EVAL_RECALL_REPARTITION', '').strip()
        if _ev_rp.isdigit() and int(_ev_rp) > 0:
            recall_df = recall_df.repartition(int(_ev_rp))
            log.logger.info(f'evaluate: recall_df repartition({int(_ev_rp)}) 以缓解 Arrow/GC OOM')

        @F.udf(returnType='array<string>')
        def get_array(c):
            if not c:
                return []
            try:
                d = json.loads(decompress_from_gzip_base64(c))
                return [k for k, _ in sorted(d.items(), key=lambda x: x[1], reverse=True)]
            except Exception:
                return []

        # post_list：与 Doris 一致（已去 label 并截断）；recalled：仅评估用（剔除 label 前）
        recall_df = recall_df.withColumn('served_recall_list', get_array('post_list'))
        if has_recalled:
            recall_df = recall_df.withColumn('recall_list', get_array('recalled'))
        else:
            recall_df = recall_df.withColumn('recall_list', F.col('served_recall_list'))

        joined = label_df.join(
            recall_df.select(user_col, 'recall_list', 'served_recall_list'),
            on=user_col,
            how='left',
        )

        # 覆盖率（召回物品/样本集物品）
        # 分母要求：评估样本集中的所有 post_id 去重（不是 label 的并集）
        # 分子：推荐去重物品与样本集的交集
        item_col = self.cfg.data.input_cols.item_col
        if sample_items_df is None:
            # 兜底：退化为 label 并集
            sample_items_df = joined.select(F.explode_outer(F.col('label_list')).alias(item_col)) \
                .where(F.col(item_col).isNotNull()) \
                .distinct()
        if sample_item_cnt is None:
            sample_item_cnt = sample_items_df.count()

        pred_items_df = joined.select(F.explode_outer(F.col('recall_list')).alias(item_col)) \
            .where(F.col(item_col).isNotNull()) \
            .distinct()
        pred_in_sample_cnt = pred_items_df.join(sample_items_df, on=item_col, how='inner').count()
        coverage = float(pred_in_sample_cnt / sample_item_cnt) if sample_item_cnt > 0 else 0.0

        # 熵：基于每个 item 在推荐列表里出现的次数（考虑重复出现次数）
        pred_item_counts = joined.select(F.explode_outer(F.col('recall_list')).alias('item')) \
            .where(F.col('item').isNotNull()) \
            .groupBy('item').count()
        pred_unique_cnt = pred_item_counts.count()
        total_preds = pred_item_counts.agg(F.sum(F.col('count')).alias('total')).collect()[0]['total']
        if total_preds is None or total_preds == 0:
            shannon_entropy_raw = 0.0
            shannon_entropy_norm_pct = 0.0
        else:
            pred_item_counts = pred_item_counts.withColumn(
                'p', F.col('count') / F.lit(float(total_preds))
            ).withColumn(
                'entropy_term', -F.col('p') * F.log(F.col('p'))
            )
            shannon_entropy_raw = pred_item_counts.agg(F.sum(F.col('entropy_term')).alias('entropy')).collect()[0]['entropy']
            # 归一化香农熵：H_norm = H / ln(K)，K 为推荐物品的去重个数
            import math
            if pred_unique_cnt is None or pred_unique_cnt <= 1 or shannon_entropy_raw is None:
                shannon_entropy_norm_pct = 0.0
            else:
                shannon_entropy_norm = float(shannon_entropy_raw) / math.log(float(pred_unique_cnt))
                shannon_entropy_norm_pct = shannon_entropy_norm * 100.0

        # 命中相关 dwell / 个数：
        # - avg_hit_playtime_s：有命中用户上，「用户内命中物品平均 dwell」再对用户取平均（与命中条数无关）。
        # - total_hit_playtime_s：先求每个用户命中 item 的总 dwell，再在评估用户上取平均（无命中=0）。
        # - avg_hit_count_per_user：评估集中每位用户的平均命中个数，无命中记 0（全用户公平）。
        # dwell_col 来自 df_raw_for_label（必须在 run() 里保留到 evaluate 结束）。
        avg_hit_playtime = None
        total_hit_playtime = None
        avg_hit_count_per_user = None
        try:
            if getattr(self, 'df_raw_for_label', None) is not None:
                item_col = self.cfg.data.input_cols.item_col
                dwell_col = self.cfg.data.input_cols.dwell_col

                # label 物品（命中过的“真实满意”物品集合）
                label_items = (
                    joined.select(
                        F.col(user_col),
                        F.explode_outer(F.col('label_list')).alias(item_col),
                    )
                    .where(F.col(item_col).isNotNull())
                    .dropDuplicates([user_col, item_col])
                )

                # label dwell 值（user+item 粒度，来自原始聚合表）
                label_dwell = (
                    self.df_raw_for_label.select(
                        F.col(user_col),
                        F.col(item_col),
                        F.col(dwell_col).alias('label_dwell'),
                    )
                )

                label_items_dwell = label_items.join(
                    label_dwell, on=[user_col, item_col], how='inner'
                )

                # 召回物品（去重到 user+item）
                pred_items = (
                    joined.select(
                        F.col(user_col),
                        F.explode_outer(F.col('recall_list')).alias(item_col),
                    )
                    .where(F.col(item_col).isNotNull())
                    .dropDuplicates([user_col, item_col])
                )

                # 命中物品：pred ∩ label，并带上该 item 的 dwell
                hit_items = pred_items.join(
                    label_items_dwell,
                    on=[user_col, item_col],
                    how='inner',
                ).select(user_col, 'label_dwell')

                eval_users = joined.select(user_col).distinct()
                # 每用户命中 item 的总播放时长，再对评估用户取平均（无命中用户按 0）
                user_hit_dwell = hit_items.groupBy(user_col).agg(F.sum(F.col('label_dwell')).alias('hit_total_dwell'))
                user_hit_dwell = eval_users.join(user_hit_dwell, on=user_col, how='left').withColumn(
                    'hit_total_dwell', F.coalesce(F.col('hit_total_dwell'), F.lit(0.0))
                )
                tot_row = user_hit_dwell.agg(F.avg(F.col('hit_total_dwell')).alias('avg_hit_total_dwell')).collect()[0]
                total_hit_playtime = (
                    float(tot_row['avg_hit_total_dwell'])
                    if tot_row and tot_row['avg_hit_total_dwell'] is not None
                    else 0.0
                )

                hit_cnt_by_user = hit_items.groupBy(user_col).agg(F.count(F.lit(1)).alias('n_hit'))
                user_hit_cnt = eval_users.join(hit_cnt_by_user, on=user_col, how='left').withColumn(
                    'n_hit', F.coalesce(F.col('n_hit'), F.lit(0))
                )
                avg_cnt_row = user_hit_cnt.agg(F.avg(F.col('n_hit')).alias('avg_n')).collect()[0]
                avg_hit_count_per_user = (
                    float(avg_cnt_row['avg_n'])
                    if avg_cnt_row and avg_cnt_row['avg_n'] is not None
                    else 0.0
                )

                # 对每个用户：命中物品的平均播放时长 A_user；再仅对「有命中」用户取平均（原语义）
                hit_user_avg = hit_items.groupBy(user_col).agg(
                    F.avg(F.col('label_dwell')).alias('A_user')
                )

                avg_row = hit_user_avg.agg(F.avg(F.col('A_user')).alias('avgA')).collect()[0]
                avg_hit_playtime = float(avg_row['avgA']) if avg_row and avg_row['avgA'] is not None else 0.0
        except Exception as e:
            log.logger.warning(f'hit dwell/count metrics compute failed: {e}')

        avg_recall_item_count = 0.0
        try:
            _sz_udf = online_served_recall_list_size_udf(online_list_limit)
            _arc = (
                joined.withColumn('_online_n', _sz_udf(F.col('served_recall_list'), F.col('label_list')))
                .agg(F.avg(F.col('_online_n')).alias('_avg_rc'))
                .collect()[0]
            )
            if _arc is not None and _arc['_avg_rc'] is not None:
                avg_recall_item_count = float(_arc['_avg_rc'])
        except Exception as e:
            log.logger.warning(f'avg online-served recall item count failed: {e}')

        summary = metric.summary(joined, truth_col='label_list', prediction_col='recall_list', ndcg_k=None, top_ks=top_ks)
        summary['route'] = route_name
        summary['name'] = summary.index
        summary = summary[['route', 'name', 'metric(%)']]

        # 追加扩展指标
        try:
            summary = pd.concat(
                [
                    summary,
                    pd.DataFrame(
                        [
                            {'route': route_name, 'name': 'coverage', 'metric(%)': f'{coverage * 100:.2f}'},
                            {'route': route_name, 'name': 'shannon_entropy', 'metric(%)': f'{float(shannon_entropy_norm_pct):.2f}'},
                            {'route': route_name, 'name': 'avg_hit_playtime_s', 'metric(%)': f'{float(avg_hit_playtime):.4f}' if avg_hit_playtime is not None else 'NA'},
                            {
                                'route': route_name,
                                'name': 'total_hit_playtime_s',
                                'metric(%)': f'{float(total_hit_playtime):.4f}' if total_hit_playtime is not None else 'NA',
                            },
                            {
                                'route': route_name,
                                'name': 'avg_hit_count_per_user',
                                'metric(%)': f'{float(avg_hit_count_per_user):.4f}' if avg_hit_count_per_user is not None else 'NA',
                            },
                            {
                                'route': route_name,
                                'name': AVG_RECALL_ITEM_COUNT_NAME,
                                'metric(%)': f'{avg_recall_item_count:.4f}',
                            },
                        ]
                    ),
                ],
                axis=0,
                ignore_index=True,
            )
        except Exception as e:
            log.logger.warning(f'append coverage/shannon_entropy failed: {e}')
        log.logger.info('offline metrics:')
        log.logger.info(summary)

        os.makedirs(osp.join(PathConfig.DATA_DIR, 'middle', 'metric'), exist_ok=True)
        p = osp.join(PathConfig.DATA_DIR, 'middle', 'metric',
                     f"{date_util.current_time()}.{self.iteration}.{route_name}.dwell.xlsx")
        summary.to_excel(p, index=False)
        log.logger.info(f'save metrics: {p}')
        return p, summary

    @timing
    def run(self):
        workflow_t0 = time.perf_counter()
        user_col = self.cfg.data.input_cols.user_col
        item_col = self.cfg.data.input_cols.item_col
        rating_col = 'rating'
        time_col = 'last_dt'
        route_cfg_root = getattr(self.cfg, 'route', {}) or {}
        routes = _route_entries(route_cfg_root)
        if not routes:
            log.logger.warning('route 未配置任何有效子键（需 type: ucf|icf），跳过全流程')
            return

        # 训练数据：在 load_data 原始数据上按 data.min_item_dwell_seconds 做采样
        # 评估 label 数据：必须从 load_data 原始数据独立构建，仅按 evaluate.* 的阈值过滤
        # 缓存目录要求：
        # - 样本集（按 dt）与 iteration/dt 无关：cache_root/sample/{day}
        # - 训练集：cache_root/df_train/{iteration}/data
        # - 评分矩阵：cache_root/df_ratings/{iteration}/{route_cache_token}/data（每路一条）
        cache_root = osp.join(PathConfig.DATA_DIR, 'muslim', 'middle', 'dwell_recall_workflow_cache')
        sample_root = osp.join(cache_root, 'sample')
        df_train_root = osp.join(cache_root, 'df_train')
        df_ratings_root = osp.join(cache_root, 'df_ratings')
        os.makedirs(sample_root, exist_ok=True)
        os.makedirs(df_train_root, exist_ok=True)
        os.makedirs(df_ratings_root, exist_ok=True)

        def _parquet_ready(p):
            if not osp.exists(p):
                return False
            if osp.isdir(p):
                success = osp.join(p, '_SUCCESS')
                if osp.exists(success):
                    return True
                # 兜底：目录非空也认为可读
                try:
                    return len(os.listdir(p)) > 0
                except Exception:
                    return False
            return False

        # 1) 构建 df_raw_for_label：从 sample_days 覆盖的每个 dt 加载样本集（按 dt 缓存）
        days = int(self.cfg.data.sample_days)
        sample_day_list = [date_util.date_minus(self.dt, i + 1, fmt='%Y-%m-%d') for i in range(days)]

        df_raw = None
        for day in sample_day_list:
            sample_day_path = osp.join(sample_root, f'{day}')
            if _parquet_ready(sample_day_path):
                df_day = self.spark.read.parquet(sample_day_path)
                log.logger.info(f'load sample from cache: {sample_day_path}')
            else:
                df_day_tmp = self._load_one_day(day)
                df_day_tmp.write.mode('overwrite').parquet(sample_day_path)
                log.logger.info(f'build sample by sql: {sample_day_path}')
                df_day = self.spark.read.parquet(sample_day_path)

            df_raw = df_day if df_raw is None else df_raw.union(df_day)

        # df_raw_for_label 需跨 SparkSession 重启可恢复：先落盘再读回
        dt_safe = str(self.dt).replace('-', '_')
        raw_union_root = osp.join(cache_root, 'df_raw_for_label', self.iteration, dt_safe)
        raw_union_path = osp.join(raw_union_root, 'data')
        os.makedirs(raw_union_root, exist_ok=True)
        df_raw.write.mode('overwrite').parquet(raw_union_path)
        self.df_raw_for_label = self.spark.read.parquet(raw_union_path)

        # def _load_local(sample_day_list):
        #     day = sample_day_list[0]
        #     sample_day_path = osp.join(sample_root, f'{day}')
        #     df_day_tmp = self._load_one_day(day)
        #     df_day_tmp.write.mode('overwrite').parquet(sample_day_path)
        #
        #     df_day = self.spark.read.parquet(sample_day_path)
        #     log.logger.info(f'load sample from cache: {sample_day_path}')
        #     return df_day.limit(1000)
        # self.df_raw_for_label = _load_local(sample_day_list)
        # df_raw = self.df_raw_for_label



        # 2) df_train：按 iteration 落盘
        iter_train_root = osp.join(df_train_root, f'{self.iteration}')
        iter_ratings_root = osp.join(df_ratings_root, f'{self.iteration}')
        df_train_path = osp.join(iter_train_root, 'data')

        df_train_tmp = self.sample_data(df_raw)
        df_train_tmp.write.mode('overwrite').parquet(df_train_path)
        log.logger.info(f'df_train built and saved: {df_train_path}')
        df_train = self.spark.read.parquet(df_train_path)

        # 先构建 label_df，供多 route 复用（避免重复计算）
        label_ckpt_root = osp.join(cache_root, 'label_df', self.iteration, dt_safe)
        label_ckpt_path = osp.join(label_ckpt_root, 'data')
        os.makedirs(label_ckpt_root, exist_ok=True)
        label_df = self._build_label_df(self.df_raw_for_label)
        label_df.write.mode('overwrite').parquet(label_ckpt_path)
        label_df = self.spark.read.parquet(label_ckpt_path)
        # 评估集统计：每个用户 label 中的“播放 item 数”分桶（用于观察评估集覆盖和热门程度）
        # 分桶区间： [0,1,2,3,4,5,6,10,20,50,100)（按 item_cnt 的整数值映射为如下 buckets）
        # [0,1)  -> 0
        # [1,2)  -> 1
        # [2,3)  -> 2
        # [3,4)  -> 3
        # [4,5)  -> 4
        # [5,6)  -> 5
        # [6,10) -> 6~9
        # [10,20)-> 10~19
        # [20,50)-> 20~49
        # [50,100)-> 50~99
        # >=100  -> >=100
        try:
            dist_df = (
                label_df
                .select(user_col, F.size(F.col('label_list')).alias('item_cnt'))
                .withColumn(
                    'item_cnt_bucket',
                    F.when(F.col('item_cnt') < 1, '[0,1)')
                    .when(F.col('item_cnt') < 2, '[1,2)')
                    .when(F.col('item_cnt') < 3, '[2,3)')
                    .when(F.col('item_cnt') < 4, '[3,4)')
                    .when(F.col('item_cnt') < 5, '[4,5)')
                    .when(F.col('item_cnt') < 6, '[5,6)')
                    .when(F.col('item_cnt') < 10, '[6,10)')
                    .when(F.col('item_cnt') < 20, '[10,20)')
                    .when(F.col('item_cnt') < 50, '[20,50)')
                    .when(F.col('item_cnt') < 100, '[50,100)')
                    .otherwise('>=100')
                )
                .withColumn(
                    'bucket_order',
                    F.when(F.col('item_cnt_bucket') == '[0,1)', 1)
                    .when(F.col('item_cnt_bucket') == '[1,2)', 2)
                    .when(F.col('item_cnt_bucket') == '[2,3)', 3)
                    .when(F.col('item_cnt_bucket') == '[3,4)', 4)
                    .when(F.col('item_cnt_bucket') == '[4,5)', 5)
                    .when(F.col('item_cnt_bucket') == '[5,6)', 6)
                    .when(F.col('item_cnt_bucket') == '[6,10)', 7)
                    .when(F.col('item_cnt_bucket') == '[10,20)', 8)
                    .when(F.col('item_cnt_bucket') == '[20,50)', 9)
                    .when(F.col('item_cnt_bucket') == '[50,100)', 10)
                    .otherwise(11)
                )
            )

            dist_agg = (
                dist_df
                .groupBy('item_cnt_bucket', 'bucket_order')
                .agg(F.count(1).alias('user_cnt'))
            )

            total_users = dist_agg.agg(F.sum(F.col('user_cnt')).alias('total')).collect()[0]['total']
            dist_agg = dist_agg.withColumn('user_ratio', F.col('user_cnt') / F.lit(float(total_users)))
            dist_pdf = dist_agg.orderBy('bucket_order').toPandas()

            log.logger.info('========== Label User ItemCnt Bucket ==========')
            log.logger.info(dist_pdf)
        except Exception as e:
            log.logger.warning(f'label user item_cnt bucket compute failed: {e}')

        # 覆盖率分母要求为：评估样本集中的所有 post_id 去重
        eval_cfg = self.cfg.evaluate
        label_days = int(eval_cfg.label_days)
        start = date_util.date_minus(self.dt, label_days, fmt='%Y-%m-%d')
        end = date_util.date_minus(self.dt, 1, fmt='%Y-%m-%d')
        item_col = self.cfg.data.input_cols.item_col
        sample_items_df = (
            self.df_raw_for_label
            .where(
                (F.col('sample_dt') >= F.lit(start)) &
                (F.col('sample_dt') <= F.lit(end))
            )
            .select(item_col)
            .where(F.col(item_col).isNotNull())
            .distinct()
        )
        sample_item_cnt = sample_items_df.count()

        # 不在此处释放 df_raw_for_label：
        # evaluate() 里还需要用到 dwell_col 来计算“命中物品的平均播放时长”指标

        recall_metrics = {}
        recall_summaries = {}
        pending_evals = []
        parq_wp = self.recall_parquet_write_partitions()
        # local[*] 下 repartition 会触发大 shuffle，所有内存压力落在 driver（executor=driver）上，易 OOM；
        # 若用户未显式配置 DWELL_SPLIT_RECALL_WRITE_PARTITIONS，则默认关闭该 repartition。
        try:
            _wp_env = os.environ.get('DWELL_SPLIT_RECALL_WRITE_PARTITIONS', '').strip()
            if (not _wp_env) and str(self.spark.sparkContext.master).startswith('local') and parq_wp:
                log.logger.info(
                    f'检测到 master={self.spark.sparkContext.master} 且未显式设置 DWELL_SPLIT_RECALL_WRITE_PARTITIONS，'
                    f'为降低 driver shuffle 内存压力，关闭 recall 写盘前 repartition（原={parq_wp}）'
                )
                parq_wp = None
        except Exception:
            pass

        _ann_top_n_cap_env = os.environ.get('DWELL_SPLIT_ANN_TOP_N_CAP', '10000').strip()
        try:
            _ann_top_n_cap = int(_ann_top_n_cap_env) if _ann_top_n_cap_env else 10000
        except ValueError:
            _ann_top_n_cap = 10000
        if _ann_top_n_cap <= 0:
            _ann_top_n_cap = 10000

        for route_key, recall_type, route_val in routes:
            if self.restart_before_each_route():
                log.logger.info(f'[{route_key}] route 开始前重启 SparkSession（可用 DWELL_SPLIT_RESTART_BEFORE_EACH_ROUTE=0 关闭）')
                self._restart_spark_session()
                # SparkSession 重启后，所有 DataFrame 需要从 Parquet 重新读回
                df_train = self.spark.read.parquet(df_train_path)
                label_df = self.spark.read.parquet(label_ckpt_path)
                self.df_raw_for_label = self.spark.read.parquet(raw_union_path)

            als_t = _cfg_get(route_val, 'als')
            if not als_t:
                log.logger.error(f'route「{route_key}」缺少 als 配置，跳过')
                continue
            part_name = _cfg_get(route_val, 'name')
            if not part_name:
                log.logger.error(f'route「{route_key}」缺少 name（召回分区名），跳过')
                continue
            ann_cfg = _cfg_get(route_val, 'ann_search') or {}
            top_n = _cfg_get(ann_cfg, 'top_n')
            if top_n is None:
                log.logger.error(f'route「{route_key}」ann_search.top_n 未配置，跳过')
                continue
            limit_v = _cfg_get(route_val, 'limit')
            if limit_v is None:
                log.logger.error(f'route「{route_key}」limit 未配置，跳过')
                continue

            strip_bh = _cfg_bool(route_val, 'exclude_behavior_history_from_output', False)

            cache_tok = _safe_route_cache_token(route_key)
            df_ratings_path = osp.join(iter_ratings_root, cache_tok, 'data')
            df_ratings_tmp = self.build_rating_matrix(df_train, als_t)
            df_ratings_tmp.write.mode('overwrite').parquet(df_ratings_path)
            log.logger.info(f'[{route_key}] df_ratings saved: {df_ratings_path}')
            df_ratings = self.spark.read.parquet(df_ratings_path)
            log.logger.info(f'[{route_key}] rating matrix rows={df_ratings.count()}')

            df_behavior = self._build_user_history(df_ratings, user_col, item_col, rating_col, time_col)
            implicit_prefs, alpha = als_implicit_params_from_cfg(als_t)
            vec_ns = f'dwell_split/{self.iteration}/{cache_tok}'
            u_path, i_path = get_user_item_embedding(
                df_ratings, user_col=user_col, item_col=item_col,
                rank=int(als_t.rank), max_iter=int(als_t.max_iter),
                reg_param=float(als_t.reg_param), test_ratio=float(als_t.test_ratio),
                rating_col=rating_col, cold_start_strategy=als_t.cold_start_strategy,
                implicit_prefs=implicit_prefs, alpha=alpha,
                vector_namespace=vec_ns,
            )
            log.logger.info(f'[{route_key}] als vectors ready: u={u_path}, i={i_path}')

            if recall_type == 'ucf':
                u_similar_path = distribute_ann_search_faiss(
                    u_path, top_n=int(top_n), id_col=user_col,
                    recall_partition=part_name, feature_col='features', spark=self.spark
                )
                log.logger.info(f'[{route_key}] ucf ann search ready: {u_similar_path}')
                log.logger.info(f'ucf strip history: {strip_bh}')
                save_path = ucf(
                    df_behavior=df_behavior, dt=self.dt,
                    id_col=user_col, behave_col='item_list',
                    rating_col='rating_list', time_col='time_list',
                    item_id_col=item_col, output_col='post_list',
                    limit=int(limit_v), ann_search_path=u_similar_path,
                    recall_partition=part_name,
                    internal_truncate=False,
                    raw_recall_col='recalled' if strip_bh else None,
                    exclude_behavior_history_from_output=strip_bh,
                    write_partitions=parq_wp,
                )
                log.logger.info(f'[{route_key}] ucf recall done: {save_path}')
            else:
                ref_r_icf = int(_cfg_get(route_val, 'recent_n', 20))
                icf_ann_config_top = int(top_n)
                top_n_faiss, min_eff_n = _icf_faiss_k_bound_from_behavior(
                    icf_ann_config_top, ref_r_icf, df_behavior, 'item_list', ann_top_n_cap=_ann_top_n_cap
                )
                log.logger.info(
                    f'[{route_key}] icf ann (FAISS K): top_n_config={icf_ann_config_top} recent_n={ref_r_icf} '
                    f'min_eff_n={min_eff_n} faiss_k={top_n_faiss} (cap={_ann_top_n_cap})；'
                    f'per-user 邻居数见 icf(ann_config_top_n) 与 recent_n 公式'
                )
                i_similar_path = distribute_ann_search_faiss(
                    i_path, top_n=int(top_n_faiss), id_col=item_col,
                    recall_partition=part_name, feature_col='features', spark=self.spark
                )
                log.logger.info(f'[{route_key}] icf ann search ready: {i_similar_path}')
                log.logger.info(f'icf strip history: {strip_bh}')
                recent_n = ref_r_icf
                save_path = icf(
                    df_behavior=df_behavior, dt=self.dt,
                    id_col=user_col, behave_col='item_list',
                    rating_col='rating_list', time_col='time_list',
                    item_id_col=item_col, output_col='post_list',
                    limit=int(limit_v), ann_search_path=i_similar_path,
                    recall_partition=part_name,
                    recent_n=recent_n,
                    ann_config_top_n=icf_ann_config_top,
                    internal_truncate=False,
                    raw_recall_col='recalled' if strip_bh else None,
                    exclude_behavior_history_from_output=strip_bh,
                    write_partitions=parq_wp,
                )
                log.logger.info(f'[{route_key}] icf recall done: {save_path}')

            pending_evals.append(
                {
                    'route_key': route_key,
                    'save_path': save_path,
                    'part_name': str(part_name),
                    'limit_v': int(limit_v),
                }
            )

        if not pending_evals:
            log.logger.warning('未产生任何待评估的召回路径（请检查 route 与各字段配置）')
            self.df_raw_for_label = None
            return

        recall_result_paths = [pe['save_path'] for pe in pending_evals]
        # 与 Doris/线上一致：先按 label 剔除已访问物品并截断，再合并入库；耗时评估置后
        for pe in pending_evals:
            overwrite_recall_parquet_exclude_labels_then_truncate(
                self.spark,
                pe['save_path'],
                label_df,
                user_col,
                int(pe['limit_v']),
                write_partitions=parq_wp,
            )

        save_cfg = self.cfg.get('save')
        doris_stream_load_done = False
        if save_cfg and save_cfg.get('middle_target_table') and recall_result_paths:
            output_cols = list(save_cfg.output_cols)
            merged_path = osp.join(
                PathConfig.DATA_DIR, 'result', 'dwell_split_merged', self.iteration, 'merged'
            )
            log.logger.info('start merge recall routes for Doris...')
            merge_recall_routes(
                recall_result_paths, output_cols, self.spark, merged_path, write_partitions=parq_wp
            )
            log_merged_recall_partition_user_stats(self.spark, merged_path, user_col)
            log.logger.info('merge recall routes done!')
            log.logger.info('start write Doris (stream load)...')
            save_result = load_and_save(self.iteration, self.dt, self.spark, merged_path)
            _elapsed_to_save = time.perf_counter() - workflow_t0
            log.logger.info(
                f'任务开始至 load_and_save 完成耗时: {_elapsed_to_save:.2f}s（约 {_elapsed_to_save / 60.0:.2f}min）'
            )
            if save_result is not None:
                gen_doris_stream_load_preflight_alarm(
                    self.iteration,
                    self.dt,
                    ok=save_result['ok'],
                    row_cnt=save_result.get('rows'),
                    target_table=save_result.get('table', ''),
                    err_msg=save_result.get('error'),
                    elapsed_minutes=_elapsed_to_save / 60.0,
                )
            if save_result is not None and not save_result['ok']:
                raise RuntimeError(save_result.get('error') or 'Doris stream load 失败')
            doris_stream_load_done = True
            log.logger.info('write Doris done!')
        elif recall_result_paths and not (save_cfg and save_cfg.get('middle_target_table')):
            log.logger.warning('已产生召回结果但未配置 cfg.save.middle_target_table，跳过合并与 Doris 写入')

        restart_eval = os.environ.get('DWELL_SPLIT_RESTART_BEFORE_EVALUATE', '1').strip().lower() not in (
            '0',
            'false',
            'no',
            'off',
        )
        if restart_eval:
            dt_safe = str(self.dt).replace('-', '_')
            ckpt_root = osp.join(PathConfig.TMP_DIR, 'dwell_split_eval_ckpt', self.iteration, dt_safe)
            label_ckpt = osp.join(ckpt_root, 'label_df')
            raw_ckpt = osp.join(ckpt_root, 'df_raw_for_label')
            log.logger.info(
                f'Doris 写入后、evaluate 前 checkpoint 落盘并重启 SparkSession，目录: {ckpt_root} '
                f'（关闭: DWELL_SPLIT_RESTART_BEFORE_EVALUATE=0）'
            )
            os.makedirs(ckpt_root, exist_ok=True)
            label_df.write.mode('overwrite').parquet(label_ckpt)
            self.df_raw_for_label.write.mode('overwrite').parquet(raw_ckpt)
            self._restart_spark_session()
            label_df = self.spark.read.parquet(label_ckpt)
            self.df_raw_for_label = self.spark.read.parquet(raw_ckpt)
            eval_cfg = self.cfg.evaluate
            label_days = int(eval_cfg.label_days)
            start = date_util.date_minus(self.dt, label_days, fmt='%Y-%m-%d')
            end = date_util.date_minus(self.dt, 1, fmt='%Y-%m-%d')
            sample_items_df = (
                self.df_raw_for_label
                .where(
                    (F.col('sample_dt') >= F.lit(start)) &
                    (F.col('sample_dt') <= F.lit(end))
                )
                .select(item_col)
                .where(F.col(item_col).isNotNull())
                .distinct()
            )
            sample_item_cnt = sample_items_df.count()

        self._configure_spark_before_evaluate()
        log.logger.info(
            '开始离线评估（主指标用各路 parquet 中间列 recalled=剔除 label 前；平均召回条数等线上口径用 post_list=入库列）'
        )
        for pe in pending_evals:
            route_key = pe['route_key']
            save_path = pe['save_path']
            part_name = pe['part_name']
            limit_v = pe['limit_v']
            metric_path, summary_df = self.evaluate(
                save_path,
                route_name=str(part_name),
                label_df=label_df,
                sample_items_df=sample_items_df,
                sample_item_cnt=sample_item_cnt,
                online_list_limit=int(limit_v)
            )
            recall_metrics[route_key] = metric_path
            recall_summaries[route_key] = summary_df

        # 最终总结：对每个启用的 route 子键打印一份评估结果
        log.logger.info('========== Final Evaluate Summary ==========')
        for route_name in recall_summaries:
            log.logger.info(f'---- route: {route_name} ----')
            log.logger.info(f'metric file: {recall_metrics.get(route_name)}')
            log.logger.info(recall_summaries[route_name])

        combined_path = None
        if recall_summaries:
            combined = pd.concat(list(recall_summaries.values()), axis=0, ignore_index=True)
            os.makedirs(osp.join(PathConfig.DATA_DIR, 'middle', 'metric'), exist_ok=True)
            combined_path = osp.join(
                PathConfig.DATA_DIR, 'middle', 'metric',
                f'{date_util.current_time()}.{self.iteration}.dwell_split_all.xlsx',
            )
            combined.to_excel(combined_path, index=False)
            log.logger.info(f'combined metrics for alarm: {combined_path}')

        if combined_path and doris_stream_load_done:
            user_stats_pdf = doris_recall_post_list_user_stats_pdf(self.spark, self.dt, user_col)
            append_recall_user_stats_to_metric_excel(combined_path, user_stats_pdf)

        log.logger.info(f'workflow done, metrics={recall_metrics}')
        # 所有 route 评估结束，释放
        self.df_raw_for_label = None

        if combined_path:
            gen_alarm(combined_path, ['recall'], iteration=self.iteration)


    @timing
    def debug(self):
        workflow_t0 = time.perf_counter()
        user_col = self.cfg.data.input_cols.user_col
        item_col = self.cfg.data.input_cols.item_col
        rating_col = 'rating'
        time_col = 'last_dt'
        route_cfg_root = getattr(self.cfg, 'route', {}) or {}
        routes = _route_entries(route_cfg_root)
        if not routes:
            log.logger.warning('route 未配置任何有效子键（需 type: ucf|icf），跳过全流程')
            return

        parq_wp = self.recall_parquet_write_partitions()

        _ann_top_n_cap_env = os.environ.get('DWELL_SPLIT_ANN_TOP_N_CAP', '10000').strip()
        try:
            _ann_top_n_cap = int(_ann_top_n_cap_env) if _ann_top_n_cap_env else 10000
        except ValueError:
            _ann_top_n_cap = 10000
        if _ann_top_n_cap <= 0:
            _ann_top_n_cap = 10000

        for route_key, recall_type, route_val in routes:
            if route_key=='dwell_icf':
                continue
            als_t = _cfg_get(route_val, 'als')
            if not als_t:
                log.logger.error(f'route「{route_key}」缺少 als 配置，跳过')
                continue
            part_name = _cfg_get(route_val, 'name')
            if not part_name:
                log.logger.error(f'route「{route_key}」缺少 name（召回分区名），跳过')
                continue
            ann_cfg = _cfg_get(route_val, 'ann_search') or {}
            top_n = _cfg_get(ann_cfg, 'top_n')
            if top_n is None:
                log.logger.error(f'route「{route_key}」ann_search.top_n 未配置，跳过')
                continue
            limit_v = _cfg_get(route_val, 'limit')
            if limit_v is None:
                log.logger.error(f'route「{route_key}」limit 未配置，跳过')
                continue

            strip_bh = _cfg_bool(route_val, 'exclude_behavior_history_from_output', False)

            cache_tok = _safe_route_cache_token(route_key)
            # cache_root = osp.join(PathConfig.DATA_DIR, 'muslim', 'middle', 'dwell_recall_workflow_cache')
            # df_train_root = osp.join(cache_root, 'df_train')
            # df_ratings_root = osp.join(cache_root, 'df_ratings')
            # iter_ratings_root = osp.join(df_ratings_root, f'{self.iteration}')
            # df_ratings_path = osp.join(iter_ratings_root, cache_tok, 'data')

            df_ratings_path = '/tmp/recall_dwell_als_hybrid_2603/dwell_ucf/data'
            df_ratings = self.spark.read.parquet(df_ratings_path)

            df_behavior = self._build_user_history(df_ratings, user_col, item_col, rating_col, time_col)
            vec_ns = f'dwell_split/{self.iteration}/{cache_tok}'

            vector_namespace = vec_ns
            vec_root = os.path.join(PathConfig.DATA_DIR, 'middle', 'vectors', str(vector_namespace))
            u_path = os.path.join(vec_root, 'user_vec')
            i_path = os.path.join(vec_root, 'item_vec')

            if recall_type == 'ucf':
                # u_similar_path = osp.join(PathConfig.DATA_DIR, 'middle', 'similar_candidate', f'{part_name}')
                u_similar_path = '/tmp/dwell_ucf_hybrid'

                log.logger.info(f'[{route_key}] ucf ann search ready: {u_similar_path}')
                log.logger.info(f'ucf strip history: {strip_bh}')
                save_path = ucf(
                    df_behavior=df_behavior, dt=self.dt,
                    id_col=user_col, behave_col='item_list',
                    rating_col='rating_list', time_col='time_list',
                    item_id_col=item_col, output_col='post_list',
                    limit=int(limit_v), ann_search_path=u_similar_path,
                    recall_partition=part_name,
                    internal_truncate=False,
                    raw_recall_col='recalled' if strip_bh else None,
                    exclude_behavior_history_from_output=strip_bh,
                    write_partitions=parq_wp,
                )
                log.logger.info(f'[{route_key}] ucf recall done: {save_path}')
            else:
                ref_r_icf = int(_cfg_get(route_val, 'recent_n', 20))
                icf_ann_config_top = int(top_n)
                top_n_faiss, min_eff_n = _icf_faiss_k_bound_from_behavior(
                    icf_ann_config_top, ref_r_icf, df_behavior, 'item_list', ann_top_n_cap=_ann_top_n_cap
                )
                log.logger.info(
                    f'[{route_key}] icf ann (FAISS K): top_n_config={icf_ann_config_top} recent_n={ref_r_icf} '
                    f'min_eff_n={min_eff_n} faiss_k={top_n_faiss} (cap={_ann_top_n_cap})；'
                    f'per-user 邻居数见 icf(ann_config_top_n) 与 recent_n 公式'
                )
                i_similar_path = osp.join(PathConfig.DATA_DIR, 'middle', 'similar_candidate', f'{part_name}')

                log.logger.info(f'[{route_key}] icf ann search ready: {i_similar_path}')
                log.logger.info(f'icf strip history: {strip_bh}')
                recent_n = ref_r_icf
                save_path = icf(
                    df_behavior=df_behavior, dt=self.dt,
                    id_col=user_col, behave_col='item_list',
                    rating_col='rating_list', time_col='time_list',
                    item_id_col=item_col, output_col='post_list',
                    limit=int(limit_v), ann_search_path=i_similar_path,
                    recall_partition=part_name,
                    recent_n=recent_n,
                    ann_config_top_n=icf_ann_config_top,
                    internal_truncate=False,
                    raw_recall_col='recalled' if strip_bh else None,
                    exclude_behavior_history_from_output=strip_bh,
                    write_partitions=parq_wp,
                )
                log.logger.info(f'[{route_key}] icf recall done: {save_path}')


if __name__ == '__main__':
    # log.init_logger('spark')
    # wf = DwellRecallWorkflowSplitAls('recall_dwell_als_hybrid_2603', '2026-05-12')
    # wf.debug()

    log.init_logger('spark')
    args = _parse_args()
    try:
        wf = DwellRecallWorkflowSplitAls(args.iteration, args.dt)
        wf.run()
    except Exception as e:
        log.logger.error(e)
        gen_alarm(None, ['recall'], iteration=args.iteration)
