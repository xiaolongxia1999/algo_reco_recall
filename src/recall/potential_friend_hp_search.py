# -*- coding: utf-8 -*-
"""
潜在好友 Node2Vec 搜参脚本：
- 读取配置，若 node2vec 某参数值为列表，则对该参数搜参
- 对每种参数组合训练 Node2Vec，可视化，保存路径包含参数
"""
import argparse
import itertools
import os
import os.path as osp

from pyspark.sql import functions as F

from spark_util import _init_spark
from utils.spark_util import DorisHelper
from utils import date_util
from conf.system import PathConfig
from utils import common_util
from recall.core.word2vec import node2vec_graph_from_edges
from recall.core.embedding_viz import visualize_embeddings, evaluate_silhouette_for_k
from lib import log


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, default='potential_friend',
                        help='配置目录名')
    parser.add_argument('--dt', type=str, default=None, help='数据截止日期（从 Doris 读时必填）')
    parser.add_argument('--sample_days', type=int, default=None)
    parser.add_argument('--data_path', type=str, default=None, help='本地数据路径，用于测试')
    parser.add_argument('--kinds', type=str, default='friend', help='kind 列表，逗号分隔，如 gift,mic,friend')
    return parser.parse_args()


def _read_config(iteration, read_common=False):
    if iteration:
        cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    elif read_common:
        cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
    else:
        raise ValueError('empty iteration and read_common')
    return common_util.read_yml_as_dict(cf_path)


def _param_to_suffix(key, val):
    """将参数转为路径后缀，如 vector_size=32 -> dim32, p=0.5 -> p0u5, n_clusters -> nc"""
    key_map = {'vector_size': 'dim', 'walk_length': 'wl', 'num_walks': 'nw',
               'window': 'win', 'min_count': 'mc', 'epochs': 'ep', 'n_clusters': 'nc'}
    k = key_map.get(key, key)
    if isinstance(val, float):
        s = str(val).replace('.', 'u')
        return f"{k}{s}"
    return f"{k}{val}"


def _expand_config(cfg):
    """
    展开 node2vec 搜参组合。n_clusters 若为 list 不参与展开，用于训练后选最优 k。
    返回: [(n2v_params, viz_params, suffix_str), ...]
    viz_params.n_clusters: 单值则固定；n_clusters_list: list 则训练后对向量做多 k 评估，选轮廓系数最优的 k。
    """
    n2v_raw = cfg.get('node2vec', {})
    viz_raw = cfg.get('embedding_viz', {})
    n_clusters_raw = viz_raw.get('n_clusters')

    all_keys = []
    all_values = []
    base_n2v = {}
    base_viz = {}

    for k, v in n2v_raw.items():
        if isinstance(v, list):
            all_keys.append(k)
            all_values.append(v)
        else:
            base_n2v[k] = v

    if n_clusters_raw is not None:
        if isinstance(n_clusters_raw, list):
            base_viz['n_clusters_list'] = n_clusters_raw
        else:
            base_viz['n_clusters'] = n_clusters_raw
    if viz_raw.get('cluster_method') is not None:
        base_viz['cluster_method'] = viz_raw['cluster_method']
    if viz_raw.get('cluster_params') is not None:
        base_viz['cluster_params'] = viz_raw['cluster_params']

    if not all_keys:
        parts = [_param_to_suffix(k, base_n2v[k]) for k in sorted(base_n2v.keys())]
        if base_viz.get('n_clusters') is not None:
            parts.append(_param_to_suffix('n_clusters', base_viz['n_clusters']))
        suffix = '_'.join(parts)
        return [(dict(base_n2v), dict(base_viz), suffix)]

    combos = []
    for vals in itertools.product(*all_values):
        n2v_params = dict(base_n2v)
        viz_params = dict(base_viz)
        parts = []
        for k, v in zip(all_keys, vals):
            n2v_params[k] = v
            parts.append(_param_to_suffix(k, v))
        suffix = '_'.join(parts)
        combos.append((n2v_params, viz_params, suffix))
    return combos


def load_from_local(spark, data_path):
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
    sql_path = osp.join(PathConfig.SQL_DIR, f'{sql_file}.sql')
    with open(sql_path, 'r', encoding='utf-8') as f:
        sql_tpl = f.read()
    helper = DorisHelper(spark, doris_cfg)
    db = doris_cfg.get('database')

    df_list = []
    for i in range(sample_days):
        d = date_util.date_minus(dt, i, fmt='%Y-%m-%d')
        sql = sql_tpl.replace('{{dt}}', d).replace('{{min_onmic_minute}}', str(data_cfg.get('min_onmic_minute', 2)))
        log.logger.info(f"load potential friend data: day={d} ({i+1}/{sample_days})")
        df_day = helper.doris_jdbc_read(sql, is_table=False, database=db, use_port=True)
        df_list.append(df_day)

    df = df_list[0]
    for df_day in df_list[1:]:
        df = df.union(df_day)
    log.logger.info(f"union done, total rows: {df.count()}")
    return df


def run(iteration, dt, sample_days_override=None, data_path=None, kinds=None):
    cfg = _read_config(iteration)
    data_cfg = cfg['data']
    sample_days = sample_days_override if sample_days_override is not None else data_cfg.get('sample_days', 14)
    n2v_raw = cfg.get('node2vec', {})
    seed = cfg.get('seed', 1024)
    biz_name = 'okey'

    kinds = kinds or ['friend']
    if isinstance(kinds, str):
        kinds = [s.strip() for s in kinds.split(',')]

    param_combos = _expand_config(cfg)
    log.logger.info(f"搜参组合数: {len(param_combos)}")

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

    # 2. 按 kind 和参数组合训练 + 可视化
    for kind_name in kinds:
        df_kind = df.filter(F.col('kind') == kind_name)
        cnt = df_kind.count()
        if cnt == 0:
            log.logger.warning(f"kind={kind_name} 无数据，跳过")
            continue
        log.logger.info(f"kind={kind_name} 数据量: {cnt}")

        for n2v_params, viz_params, param_suffix in param_combos:
            output_name_base = f'potential_friend_n2v_{kind_name}_{param_suffix}'
            log.logger.info(f"训练: kind={kind_name}, params={param_suffix}")

            emb_path = node2vec_graph_from_edges(
                df_kind,
                u_col='user_id',
                v_col='friend_id',
                weight_col='weight',
                n2v_params=n2v_params,
                output_cols=['node_id', 'features'],
                biz_name=biz_name,
                output_name=output_name_base,
                seed=seed,
            )
            log.logger.info(f"node2vec [{kind_name}] [{param_suffix}] 训练完成: {emb_path}")

            n_clusters_list = viz_params.get('n_clusters_list')
            cluster_method = viz_params.get('cluster_method', 'kmeans')
            cluster_params = viz_params.get('cluster_params') or {}
            if n_clusters_list:
                # n_clusters 为列表：对向量做多 k 聚类，打印各 k 轮廓系数，选最优 k
                scores = evaluate_silhouette_for_k(
                    emb_path, n_clusters_list, feature_col='features', seed=seed,
                    cluster_method=cluster_method, cluster_params=cluster_params,
                )
                for k, sil in sorted(scores.items()):
                    log.logger.info(f"  k={k} 轮廓系数: {sil:.4f}")
                if scores:
                    best_k = max(scores, key=scores.get)
                    log.logger.info(f"  最优 k={best_k}, 轮廓系数={scores[best_k]:.4f}")
                    n_clusters = best_k
                    output_name = f"{output_name_base}_nc{best_k}"
                else:
                    n_clusters = None
                    output_name = output_name_base
            else:
                n_clusters = viz_params.get('n_clusters')
                output_name = output_name_base

            try:
                out = visualize_embeddings(
                    emb_path,
                    id_col='node_id',
                    feature_col='features',
                    biz_name=biz_name,
                    iteration=iteration,
                    output_name=output_name,
                    n_clusters=n_clusters,
                    seed=seed,
                    cluster_method=cluster_method,
                    cluster_params=cluster_params,
                )
                if out is not None:
                    out_path, sil_score = out
                    log.logger.info(f"viz [{kind_name}] [{param_suffix}] 已保存: {out_path}, 轮廓系数: {sil_score:.4f}")
            except Exception as e:
                log.logger.warning(f"viz [{kind_name}] [{param_suffix}] 失败: {e}")


if __name__ == '__main__':
    log.init_logger('spark')
    args = _parse_args()
    kinds = [s.strip() for s in args.kinds.split(',')] if args.kinds else ['friend']
    log.logger.info(f"potential_friend_hp_search: iteration={args.iteration}, dt={args.dt}, kinds={kinds}, data_path={args.data_path}")
    run(args.iteration, args.dt, args.sample_days, args.data_path, kinds)
