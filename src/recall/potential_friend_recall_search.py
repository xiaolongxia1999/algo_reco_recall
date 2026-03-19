# -*- coding: utf-8 -*-
"""
潜在好友 Node2Vec 搜参（Recall@N 评估）：
1. 只读一遍 SQL，加载数据集并存储到本地
2. Node2Vec 训练，无聚类
3. iteration 对应配置：node2vec 属性若为列表，则每个组合都训练
4. 评估方式：好友召回率 Recall@N（N=5,10,20,50,100）
"""
import argparse
import itertools
import os
import os.path as osp

import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from sklearn.neighbors import NearestNeighbors

from spark_util import _init_spark
from utils.spark_util import DorisHelper
from utils import date_util
from conf.system import PathConfig
from utils import common_util
from recall.core.word2vec import node2vec_graph_from_edges
from lib import log


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, default='potential_friend_recall_search', help='配置目录名')
    parser.add_argument('--dt', type=str, default=None, help='数据截止日期（从 Doris 读时必填）')
    parser.add_argument('--sample_days', type=int, default=None)
    parser.add_argument('--data_path', type=str, default=None, help='本地数据路径，若已有则跳过加载')
    parser.add_argument('--kinds', type=str, default='friend', help='kind 列表，逗号分隔')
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
    key_map = {'vector_size': 'dim', 'walk_length': 'wl', 'num_walks': 'nw',
               'window': 'win', 'min_count': 'mc', 'epochs': 'ep', 'p': 'p', 'q': 'q'}
    k = key_map.get(key, key)
    if isinstance(val, float):
        s = str(val).replace('.', 'u')
        return f"{k}{s}"
    return f"{k}{val}"


# node2vec 默认值（与 node2vec_graph_from_edges 内部一致）
N2V_DEFAULTS = {
    'vector_size': 32,
    'window': 10,
    'min_count': 1,
    'workers': 4,
    'epochs': 10,
    'walk_length': 80,
    'num_walks': 10,
    'p': 1.0,
    'q': 1.0,
}


def _expand_node2vec_config(cfg):
    """
    展开 node2vec 搜参组合。
    配置支持 default（默认值）和 run（运行值）：
    - default: 各参数默认值，未显式给出的用 N2V_DEFAULTS
    - run: 真实运行值；若某参数为列表，则只修改该参数做单变量 sweep，其他用 default
    返回 [(n2v_params, suffix_str), ...]
    """
    n2v_raw = cfg.get('node2vec', {})
    default_raw = n2v_raw.get('default') or {}
    run_raw = n2v_raw.get('run') or n2v_raw  # 无 run 时整块即 run

    # 默认配置：N2V_DEFAULTS + default 覆盖
    base_n2v = {**N2V_DEFAULTS, **{k: v for k, v in default_raw.items() if not isinstance(v, list)}}

    # 运行配置中的标量：合并到 base
    list_params = {}
    for k, v in run_raw.items():
        if isinstance(v, list):
            list_params[k] = v
        else:
            base_n2v[k] = v

    if not list_params:
        parts = [_param_to_suffix(k, base_n2v[k]) for k in sorted(base_n2v.keys())]
        return [(dict(base_n2v), '_'.join(parts))]

    combos = []
    for param_key, param_values in list_params.items():
        for val in param_values:
            n2v_params = dict(base_n2v)
            n2v_params[param_key] = val
            suffix = _param_to_suffix(param_key, val)
            combos.append((n2v_params, suffix))
    return combos


def load_potential_friend_data(spark, sql_file, dt, sample_days, doris_cfg, data_cfg):
    """从 Doris 加载好友数据"""
    sql_path = osp.join(PathConfig.SQL_DIR, f'{sql_file}.sql')
    with open(sql_path, 'r', encoding='utf-8') as f:
        sql_tpl = f.read()
    helper = DorisHelper(spark, doris_cfg)
    db = doris_cfg.get('database')

    df_list = []
    assert sample_days == 1, '好友只能用1天的'
    for i in range(sample_days):
        d = date_util.date_minus(dt, i, fmt='%Y-%m-%d')
        sql = sql_tpl.replace('{{dt}}', d).replace('{{min_onmic_minute}}', str(data_cfg.get('min_onmic_minute', 2)))
        if '{{N}}' in sql_tpl:
            sql = sql.replace('{{N}}', '0')
        log.logger.info(f"load potential friend data: day={d} ({i+1}/{sample_days})")
        df_day = helper.doris_jdbc_read(sql, is_table=False, database=db, use_port=True)
        df_list.append(df_day)

    df = df_list[0]
    for df_day in df_list[1:]:
        df = df.union(df_day)
    log.logger.info(f"union done, total rows: {df.count()}")
    return df


def save_data_to_local(df, save_path):
    """将 Spark DataFrame 存储到本地 parquet"""
    os.makedirs(osp.dirname(save_path), exist_ok=True)
    df.write.mode('overwrite').parquet(save_path)
    log.logger.info(f"数据已保存到本地: {save_path}")


def load_from_local(spark, data_path):
    """从本地加载数据（parquet 或 csv）"""
    path = osp.abspath(data_path)
    if not osp.exists(path):
        raise FileNotFoundError(f"数据文件不存在: {path}")
    if path.endswith('.parquet') or (osp.isdir(path) and any(f.startswith('part-') for f in os.listdir(path))):
        df = spark.read.parquet(path)
    else:
        pdf = pd.read_csv(path)
        for c in ['user_id', 'friend_id', 'kind', 'weight']:
            if c not in pdf.columns:
                raise ValueError(f"数据需含列 {c}，当前列: {pdf.columns.tolist()}")
        df = spark.createDataFrame(pdf[['user_id', 'friend_id', 'kind', 'weight']])
    log.logger.info(f"从本地加载: {path}, rows={df.count()}")
    return df


def evaluate_recall_at_n(emb_path, edges_pdf, n_list=(5, 10, 20, 50, 100), feature_col='features'):
    """
    计算好友召回率 Recall@N。
    对每个用户 u，取其 top-N 相似用户，Recall@N = |好友 ∩ top-N| / |好友|，再对所有用户取平均。
    :param emb_path: embedding parquet 路径
    :param edges_pdf: 边数据 DataFrame (user_id, friend_id)，用于构建 user->friends
    :param n_list: N 列表
    :param feature_col: 向量列名
    :return: {N: recall_score}
    """
    try:
        emb_df = pd.read_parquet(emb_path)
    except Exception:
        return {}

    if emb_df.empty:
        return {}

    # 构建用户真实标签：
    # - 有 rank: 按 rank 升序（即加好友时间降序）形成有序标签
    # - 无 rank: 保持兼容，去重后作为无序标签
    has_rank = 'rank' in edges_pdf.columns
    if has_rank:
        edges_pdf = edges_pdf.sort_values(['user_id', 'rank'], ascending=[True, True])
        user_labels = {}
        for _, row in edges_pdf.iterrows():
            u, f = str(row['user_id']), str(row['friend_id'])
            if u == f:
                continue
            user_labels.setdefault(u, [])
            # 同一好友只保留第一次出现（更高时效标签）
            if f not in user_labels[u]:
                user_labels[u].append(f)
    else:
        user_labels = {}
        for _, row in edges_pdf.iterrows():
            u, f = str(row['user_id']), str(row['friend_id'])
            if u != f:
                user_labels.setdefault(u, [])
                if f not in user_labels[u]:
                    user_labels[u].append(f)

    # 构建 node_id -> index, index -> node_id
    node_ids = emb_df['node_id'].astype(str).tolist()
    node_to_idx = {n: i for i, n in enumerate(node_ids)}

    X = np.array(emb_df[feature_col].tolist(), dtype=np.float32)
    n_nodes = len(X)
    if n_nodes < 2:
        return {}

    # 归一化，便于余弦相似度
    norms = np.linalg.norm(X, axis=1, keepdims=True)
    norms[norms < 1e-8] = 1.0
    X_norm = X / norms

    max_n = max(n_list)
    nn = NearestNeighbors(n_neighbors=min(max_n + 2, n_nodes), metric='cosine', algorithm='brute')
    nn.fit(X_norm)
    _, indices = nn.kneighbors(X_norm)

    results = {}
    for N in n_list:
        if N < 1 or N >= n_nodes:
            continue
        recalls = []
        for i, u in enumerate(node_ids):
            if u not in user_labels or not user_labels[u]:
                continue
            labels_n = user_labels[u][:N] if has_rank else user_labels[u]
            if not labels_n:
                continue
            # indices[i, 0] 通常是自身（cosine_dist=0），取 1:N+1 排除自身
            top_n_indices = indices[i, 1:N + 1]
            top_n_nodes = {node_ids[j] for j in top_n_indices}
            hits = len(set(labels_n) & top_n_nodes)
            recalls.append(hits / len(labels_n))
        results[N] = float(np.mean(recalls)) if recalls else 0.0
    return results


def run(iteration, dt, sample_days_override=None, data_path=None, kinds=None):
    cfg = _read_config(iteration)
    data_cfg = cfg['data']
    sample_days = sample_days_override if sample_days_override is not None else data_cfg.get('sample_days', 1)
    seed = cfg.get('seed', 1024)
    biz_name = 'okey'
    recall_n_list = cfg.get('recall_n_list', [5, 10, 20, 50, 100])

    kinds = kinds or ['friend']
    if isinstance(kinds, str):
        kinds = [s.strip() for s in kinds.split(',')]

    param_combos = _expand_node2vec_config(cfg)
    log.logger.info(f"搜参组合数: {len(param_combos)}, Recall@N: {recall_n_list}")

    spark = _init_spark()
    data_dir = osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'potential_friend_recall')
    os.makedirs(data_dir, exist_ok=True)
    local_data_path = osp.join(data_dir, 'edges')  # parquet 写入目录

    # 1. 加载数据：若指定 data_path 且存在则直接用；否则从 Doris 读并保存到本地
    if data_path and osp.exists(osp.abspath(data_path.rstrip('/'))):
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
        save_data_to_local(df, local_data_path)
        df = df.cache()

    if df.count() == 0:
        log.logger.warning("无数据，退出")
        return

    explore_results = []

    for kind_name in kinds:
        df_kind = df.filter(F.col('kind') == kind_name)
        cnt = df_kind.count()
        if cnt == 0:
            log.logger.warning(f"kind={kind_name} 无数据，跳过")
            continue
        log.logger.info(f"kind={kind_name} 数据量: {cnt}")

        label_cols = ['user_id', 'friend_id']
        if 'rank' in df_kind.columns:
            label_cols.append('rank')
        edges_pdf = df_kind.select(*label_cols).toPandas()

        for n2v_params, param_suffix in param_combos:
            output_name = f'potential_friend_n2v_{kind_name}_{param_suffix}'
            log.logger.info(f"训练: kind={kind_name}, params={param_suffix}")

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
            log.logger.info(f"node2vec [{kind_name}] [{param_suffix}] 训练完成: {emb_path}")

            scores = evaluate_recall_at_n(emb_path, edges_pdf, n_list=recall_n_list, feature_col='features')
            for n_val, rec in sorted(scores.items()):
                log.logger.info(f"  Recall@{n_val}: {rec:.4f}")
            if scores:
                explore_results.append((kind_name, param_suffix, scores, cnt))

    if explore_results:
        log.logger.info("")
        log.logger.info("========== 探索结果：Recall@N ==========")
        header = "kind   | param_suffix | " + " | ".join(f"R@{n}" for n in sorted(recall_n_list))
        log.logger.info(header)
        log.logger.info("-" * len(header))
        for kind_name, param_suffix, scores, cnt in explore_results:
            row = f"{kind_name:<6} | {param_suffix:<12} | " + " | ".join(f"{scores.get(n, 0):.4f}" for n in sorted(recall_n_list))
            log.logger.info(row)
        log.logger.info("")


if __name__ == '__main__':
    log.init_logger('spark')
    args = _parse_args()
    kinds = [s.strip() for s in args.kinds.split(',')] if args.kinds else ['friend']
    log.logger.info(f"potential_friend_recall_search: iteration={args.iteration}, dt={args.dt}, kinds={kinds}")
    run(args.iteration, args.dt, args.sample_days, args.data_path, kinds)
