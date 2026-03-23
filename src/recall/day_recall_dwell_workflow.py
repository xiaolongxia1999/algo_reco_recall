# -*- coding: utf-8 -*-
"""
基于用户-item停留时长的离线召回流程（类式实现）：
1) 按 sample_days 每次读 1 天并 union
2) 采样：过滤总播放时长低于阈值的 item
3) 构建评分矩阵（rating = 播放时长秒）
4) 训练 ALS 向量 + ANN + ICF 召回
5) 离线评估：label 为近 N 天播放/点击且时长超过阈值的 item，按时间降序；输出 recall/precision/hit@N
"""
import argparse
import json
import os
import os.path as osp

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from conf.system import PathConfig
from lib import log
from recall.core import metric
from recall.core.als import get_user_item_embedding
from recall.core.ann_search import distribute_ann_search_faiss
from recall.route.ucf import ucf
from recall.route.icf import icf
from spark_util import _init_spark
from utils import common_util, date_util
from utils.common_util import decompress_from_gzip_base64
from utils.spark_util import DorisHelper
from utils.time_util import timing


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, required=True, help='配置目录名，如 recall_dwell_als')
    parser.add_argument('--dt', type=str, required=True, help='任务日期，格式 yyyy-MM-dd')
    return parser.parse_args()


class DwellRecallWorkflow(object):
    def __init__(self, iteration, dt):
        self.iteration = iteration
        self.dt = dt
        self.cfg = self._read_config(iteration)
        self.spark = _init_spark()
        self.doris_cfg = self._read_config(read_common=True).doris
        self.helper = DorisHelper(self.spark, self.doris_cfg)
        self.db = self.doris_cfg.database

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

    def build_rating_matrix(self, df):
        user_col = self.cfg.data.input_cols.user_col
        item_col = self.cfg.data.input_cols.item_col
        dwell_col = self.cfg.data.input_cols.dwell_col

        # 评分 = 用户对 item 的总播放时长(秒)
        df_ratings = df.groupBy(user_col, item_col).agg(
            F.sum(F.col(dwell_col)).alias('total_dwell_s'),
            F.max(F.col('sample_dt')).alias('last_dt')
        ).withColumn(
            'rating', F.col('total_dwell_s')
        )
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
    def evaluate(self, recall_path, route_name, label_df=None):
        user_col = self.cfg.data.input_cols.user_col
        top_ks = list(self.cfg.evaluate.top_ks)

        if label_df is None:
            label_df = self._build_label_df(self.df_sampled_for_label)
        recall_df = self.spark.read.parquet(recall_path)

        @F.udf(returnType='array<string>')
        def get_array(c):
            if not c:
                return []
            try:
                d = json.loads(decompress_from_gzip_base64(c))
                return [k for k, _ in sorted(d.items(), key=lambda x: x[1], reverse=True)]
            except Exception:
                return []

        joined = label_df.join(recall_df.withColumn('recall_list', get_array('post_list')).select(user_col, 'recall_list'),
                               on=user_col, how='left')
        summary = metric.summary(joined, truth_col='label_list', prediction_col='recall_list', ndcg_k=None, top_ks=top_ks)
        summary['route'] = route_name
        summary['name'] = summary.index
        summary = summary[['route', 'name', 'metric(%)']]
        log.logger.info('offline metrics:')
        log.logger.info(summary)

        os.makedirs(osp.join(PathConfig.DATA_DIR, 'middle', 'metric'), exist_ok=True)
        p = osp.join(PathConfig.DATA_DIR, 'middle', 'metric',
                     f"{date_util.current_time()}.{self.iteration}.{route_name}.dwell.xlsx")
        summary.to_excel(p, index=False)
        log.logger.info(f'save metrics: {p}')
        return p

    @timing
    def run(self):
        data_cfg = self.cfg.data
        als_cfg = self.cfg.als
        user_col = data_cfg.input_cols.user_col
        item_col = data_cfg.input_cols.item_col
        rating_col = 'rating'
        time_col = 'last_dt'
        route_cfg_root = getattr(self.cfg, 'route', {}) or {}

        # 训练数据：在 load_data 原始数据上按 data.min_item_dwell_seconds 做采样
        # 评估 label 数据：必须从 load_data 原始数据独立构建，仅按 evaluate.* 的阈值过滤
        # 避免内存 cache 过大：用 DISK_ONLY 落盘复用中间结果
        # 避免内存 cache：中间数据落盘（parquet），需要时重新 load
        cache_root = osp.join(
            PathConfig.DATA_DIR,
            'middle',
            'dwell_recall_workflow_cache',
            self.iteration,
            f'dt={self.dt}',
        )
        os.makedirs(cache_root, exist_ok=True)

        df_raw_path = osp.join(cache_root, 'df_raw')
        df_train_path = osp.join(cache_root, 'df_train')
        df_ratings_path = osp.join(cache_root, 'df_ratings')

        # raw
        df_raw_tmp = self.load_data()
        df_raw_tmp.write.mode('overwrite').parquet(df_raw_path)
        log.logger.info(f'df_raw saved: {df_raw_path}')
        df_raw = self.spark.read.parquet(df_raw_path)
        self.df_raw_for_label = df_raw

        # train sample
        df_train_tmp = self.sample_data(df_raw)
        df_train_tmp.write.mode('overwrite').parquet(df_train_path)
        log.logger.info(f'df_train saved: {df_train_path}')
        df_train = self.spark.read.parquet(df_train_path)

        # ratings
        df_ratings_tmp = self.build_rating_matrix(df_train)
        df_ratings_tmp.write.mode('overwrite').parquet(df_ratings_path)
        log.logger.info(f'df_ratings saved: {df_ratings_path}')
        df_ratings = self.spark.read.parquet(df_ratings_path)
        log.logger.info(f'rating matrix rows={df_ratings.count()}')

        df_behavior = self._build_user_history(df_ratings, user_col, item_col, rating_col, time_col)

        u_path, i_path = get_user_item_embedding(
            df_ratings, user_col=user_col, item_col=item_col,
            rank=int(als_cfg.rank), max_iter=int(als_cfg.max_iter),
            reg_param=float(als_cfg.reg_param), test_ratio=float(als_cfg.test_ratio),
            rating_col=rating_col, cold_start_strategy=als_cfg.cold_start_strategy
        )
        log.logger.info(f'als vectors ready: u={u_path}, i={i_path}')

        # 先构建 label_df，供多 route 复用（避免重复计算）
        label_df = self._build_label_df(self.df_raw_for_label)
        self.df_raw_for_label = None

        recall_metrics = {}

        # ucf
        route_ucf = route_cfg_root.get('ucf') if hasattr(route_cfg_root, 'get') else None
        if route_ucf:
            u_similar_path = distribute_ann_search_faiss(
                u_path, top_n=int(route_ucf.ann_search.top_n), id_col=user_col,
                recall_partition=route_ucf.name, feature_col='features', spark=self.spark
            )
            log.logger.info(f'ucf ann search ready: {u_similar_path}')

            ucf_save_path = ucf(
                df_behavior=df_behavior, dt=self.dt,
                id_col=user_col, behave_col='item_list',
                rating_col='rating_list', time_col='time_list',
                item_id_col=item_col, output_col='post_list',
                limit=int(route_ucf.limit), ann_search_path=u_similar_path,
                recall_partition=route_ucf.name
            )
            log.logger.info(f'ucf recall done: {ucf_save_path}')

            metric_path = self.evaluate(ucf_save_path, route_name='ucf', label_df=label_df)
            recall_metrics['ucf'] = metric_path

        # icf
        route_icf = route_cfg_root.get('icf') if hasattr(route_cfg_root, 'get') else None
        if route_icf:
            i_similar_path = distribute_ann_search_faiss(
                i_path, top_n=int(route_icf.ann_search.top_n), id_col=item_col,
                recall_partition=route_icf.name, feature_col='features', spark=self.spark
            )
            log.logger.info(f'icf ann search ready: {i_similar_path}')

            icf_save_path = icf(
                df_behavior=df_behavior, dt=self.dt,
                id_col=user_col, behave_col='item_list',
                rating_col='rating_list', time_col='time_list',
                item_id_col=item_col, output_col='post_list',
                limit=int(route_icf.limit), ann_search_path=i_similar_path,
                recall_partition=route_icf.name,
                recent_n=int(route_icf.recent_n)
            )
            log.logger.info(f'icf recall done: {icf_save_path}')

            metric_path = self.evaluate(icf_save_path, route_name='icf', label_df=label_df)
            recall_metrics['icf'] = metric_path

        if not recall_metrics:
            log.logger.warning('route 未配置任何可用 key（ucf/icf），跳过召回与评估')
            return

        log.logger.info(f'workflow done, metrics={recall_metrics}')


if __name__ == '__main__':
    log.init_logger('spark')
    args = _parse_args()
    wf = DwellRecallWorkflow(args.iteration, args.dt)
    wf.run()
