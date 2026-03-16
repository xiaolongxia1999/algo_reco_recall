# -*- coding: utf-8 -*-
"""
潜在好友 Node2Vec 工作流：
1. 读取 N 天 sample_potential_friend_d 数据
2. 构建有向加权图 (user_id -> friend_id, weight)，训练 Node2Vec
3. PCA/t-SNE 可视化并保存
"""
import argparse
import os
import os.path as osp

from pyspark.sql import functions as F

from spark_util import _init_spark
from utils.spark_util import DorisHelper
from utils import date_util
from conf.system import PathConfig
from utils import common_util
from recall.core.word2vec import node2vec_graph_from_edges
from recall.core.embedding_viz import visualize_embeddings
from lib import log


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, default='potential_friend',
                        help='配置目录名，默认 potential_friend')
    parser.add_argument('--dt', type=str, default=None, help='数据截止日期，如 2026-03-01（从 Doris 读时必填）')
    parser.add_argument('--sample_days', type=int, default=None,
                        help='读取近 N 天数据，不传则用配置文件中的 sample_days')
    parser.add_argument('--data_path', type=str, default=None,
                        help='本地数据路径（Excel/CSV），用于测试；指定后不从 Doris 读')
    return parser.parse_args()


def _read_config(iteration, read_common=False):
    if iteration:
        cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    elif read_common:
        cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
    else:
        raise ValueError('empty iteration and read_common')
    return common_util.read_yml_as_dict(cf_path)


def load_from_local(spark, data_path):
    """从本地 Excel/CSV 读取，需含 user_id, friend_id, kind, weight 列"""
    import pandas as pd
    path = osp.abspath(data_path)
    if not osp.exists(path):
        raise FileNotFoundError(f"数据文件不存在: {path}")
    if path.endswith(('.xlsx', '.xls')):
        pdf = pd.read_excel(path)
    else:
        pdf = pd.read_csv(path)
    for c in ['user_id', 'friend_id', 'kind', 'weight']:
        if c not in pdf.columns:
            raise ValueError(f"数据需含列 {c}，当前列: {pdf.columns.tolist()}")
    df = spark.createDataFrame(pdf[['user_id', 'friend_id', 'kind', 'weight']])
    log.logger.info(f"从本地加载: {path}, rows={df.count()}")
    return df


def load_potential_friend_data(spark, sql_file, dt, sample_days, doris_cfg, data_cfg):
    """
    从 Doris 读取 dt 当天及近 sample_days 天数据。
    各天执行一次 SQL（{{sample_days}}=0 取单日），再将各 DataFrame union。
    """
    sql_path = osp.join(PathConfig.SQL_DIR, f'{sql_file}.sql')
    with open(sql_path, 'r', encoding='utf-8') as f:
        sql_tpl = f.read()
    helper = DorisHelper(spark, doris_cfg)
    db = doris_cfg.get('database')

    df_list = []
    for i in range(sample_days):
        d = date_util.date_minus(dt, i, fmt='%Y-%m-%d')  # dt, dt-1, ..., dt-(sample_days-1)
        sql = sql_tpl.replace('{{dt}}', d).replace('{{min_onmic_minute}}', str(data_cfg['min_onmic_minute']))  # 单日
        log.logger.info(f"load potential friend data: day={d} ({i+1}/{sample_days})")
        df_day = helper.doris_jdbc_read(sql, is_table=False, database=db, use_port=True)
        df_list.append(df_day)

    df = df_list[0]
    for df_day in df_list[1:]:
        df = df.union(df_day)
    log.logger.info(f"union done, total rows: {df.count()}")
    return df


def run(iteration, dt, sample_days_override=None, data_path=None):
    cfg = _read_config(iteration)
    data_cfg = cfg['data']
    sample_days = sample_days_override if sample_days_override is not None else data_cfg.get('sample_days', 14)
    n2v_params = cfg.get('node2vec', {})
    seed = cfg.get('seed', 1024)
    biz_name = 'okey'

    spark = _init_spark()
    os.makedirs(osp.join(PathConfig.DATA_DIR, biz_name), exist_ok=True)

    # 1. 加载数据
    if data_path:
        df = load_from_local(spark, data_path)
    else:
        if not dt:
            raise ValueError("从 Doris 读数据时需指定 --dt")
        common_cfg = _read_config(None, read_common=True)
        doris_cfg = common_cfg.get('doris') or common_cfg.get('jdbc', {})
        if not doris_cfg:
            raise ValueError("common.yaml 中需配置 doris 或 jdbc")
        sql_file = data_cfg['sql_file']
        df = load_potential_friend_data(spark, sql_file, dt, sample_days, doris_cfg, data_cfg)
    if df.count() == 0:
        log.logger.warning("无数据，退出")
        return

    # 2. 按 kind (gift/mic) 分别训练 Node2Vec 并可视化
    # for kind_name in ('gift', 'mic', 'friend'):
    for kind_name in ['friend']:
        df_kind = df.filter(F.col('kind') == kind_name)
        cnt = df_kind.count()
        if cnt == 0:
            log.logger.warning(f"kind={kind_name} 无数据，跳过")
            continue
        log.logger.info(f"kind={kind_name} 数据量: {cnt}")

        output_name = f'potential_friend_n2v_{kind_name}'
        emb_path = node2vec_graph_from_edges(
            df_kind,
            u_col='user_id',
            v_col='friend_id',
            weight_col='weight',
            n2v_params=n2v_params,
            output_cols=['node_id', 'features'],
            biz_name=biz_name,
            output_name=output_name,
            seed=seed,
        )
        log.logger.info(f"node2vec [{kind_name}] 训练完成: {emb_path}")

        try:
            out = visualize_embeddings(
                emb_path,
                id_col='node_id',
                feature_col='features',
                biz_name=biz_name,
                iteration=iteration,
                output_name=output_name,
                seed=seed,
            )
            if out is not None:
                out_path, sil_score = out
                log.logger.info(f"embedding viz [{kind_name}] 已保存: {out_path}, 轮廓系数: {sil_score:.4f}")
        except Exception as e:
            log.logger.warning(f"embedding viz [{kind_name}] 失败: {e}")


if __name__ == '__main__':
    log.init_logger('spark')
    args = _parse_args()
    log.logger.info(f"potential_friend_workflow: iteration={args.iteration}, dt={args.dt}, sample_days={args.sample_days}, data_path={args.data_path}")
    run(args.iteration, args.dt, args.sample_days, args.data_path)
