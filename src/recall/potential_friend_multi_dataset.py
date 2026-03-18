# -*- coding: utf-8 -*-
"""
多数据集 Node2Vec 训练：探索不同最少好友数(min_friend_cnt)下，Node2Vec 训练效果与轮廓系数变化。
- 只读一遍 SQL，加载全量数据
- 在内存中按多个 min_friend_cnt 过滤，生成不同数据集
- 每个数据集做 Node2Vec 训练、聚类 k 搜参
- 结束时输出 min_friend_cnt vs 最优轮廓系数 对比表，便于分析趋势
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
from recall.core.embedding_viz import visualize_embeddings, evaluate_silhouette_for_k
from lib import log

# 复用 hp_search 的逻辑
from recall.potential_friend_hp_search import (
    _read_config,
    _expand_config,
    load_from_local,
)


def filter_by_min_friend_cnt(df, min_friend_cnt):
    """按 min_friend_cnt 过滤：只保留好友数 >= N 的用户及其边（依赖 SQL 已输出的 friend_cnt 列）"""
    if 'friend_cnt' not in df.columns:
        # 兼容本地数据无 friend_cnt：在 Spark 中计算
        user_friend_cnt = df.groupBy('user_id').agg(F.countDistinct('friend_id').alias('friend_cnt'))
        df = df.join(user_friend_cnt, 'user_id')
    return df.filter(F.col('friend_cnt') >= min_friend_cnt).drop('friend_cnt')


def load_potential_friend_data(spark, sql_file, dt, sample_days, doris_cfg, data_cfg):
    """加载全量数据（不按 min_friend_cnt 过滤），供后续在内存中按多个 N 过滤"""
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
            sql = sql.replace('{{N}}', '0')  # 加载全量，用 0 表示不过滤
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
    min_friend_cnt_raw = data_cfg.get('min_friend_cnt')
    seed = cfg.get('seed', 1024)
    biz_name = 'okey'

    kinds = kinds or ['friend']
    if isinstance(kinds, str):
        kinds = [s.strip() for s in kinds.split(',')]

    # min_friend_cnt 为列表时生成多个数据集
    if isinstance(min_friend_cnt_raw, list):
        n_values = [int(x) for x in min_friend_cnt_raw]
    else:
        n_values = [None] if min_friend_cnt_raw is None else [int(min_friend_cnt_raw)]

    param_combos = _expand_config(cfg)
    log.logger.info(f"数据集数: {len(n_values)}, 搜参组合数: {len(param_combos)}")

    # 探索结果：收集 (min_friend_cnt, kind, best_k, best_silhouette, user_cnt) 便于对比
    explore_results = []

    spark = _init_spark()
    os.makedirs(osp.join(PathConfig.DATA_DIR, biz_name), exist_ok=True)

    # 1. 只读一遍数据（SQL 或本地）
    if data_path:
        df_all = load_from_local(spark, data_path)
    else:
        if not dt:
            raise ValueError("从 Doris 读数据时需指定 --dt")
        common_cfg = _read_config(None, read_common=True)
        doris_cfg = common_cfg.get('doris') or common_cfg.get('jdbc', {})
        if not doris_cfg:
            raise ValueError("common.yaml 中需配置 doris 或 jdbc")
        sql_file = data_cfg['sql_file']
        df_all = load_potential_friend_data(spark, sql_file, dt, sample_days, doris_cfg, data_cfg)
    log.logger.info(f"全量数据加载完成，行数: {df_all.count()}")
    df_all = df_all.cache()

    for n_val in n_values:
        dataset_suffix = f"minfc{n_val}" if n_val is not None else "minfc_all"
        log.logger.info(f"========== 数据集 min_friend_cnt={n_val} ==========")

        # 2. 按 min_friend_cnt 在内存中过滤
        if n_val is not None:
            df = filter_by_min_friend_cnt(df_all, n_val)
        else:
            df = df_all

        if df.count() == 0:
            log.logger.warning(f"min_friend_cnt={n_val} 无数据，跳过")
            continue

        # 2. 按 kind 和参数组合训练 + 可视化
        for kind_name in kinds:
            df_kind = df.filter(F.col('kind') == kind_name)
            cnt = df_kind.count()
            if cnt == 0:
                log.logger.warning(f"kind={kind_name} 无数据，跳过")
                continue
            log.logger.info(f"kind={kind_name} 数据量: {cnt}")

            for n2v_params, viz_params, param_suffix in param_combos:
                output_name_base = f'potential_friend_n2v_{kind_name}_{dataset_suffix}_{param_suffix}'
                log.logger.info(f"训练: kind={kind_name}, min_friend_cnt={n_val}, params={param_suffix}")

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
                log.logger.info(f"node2vec [{kind_name}] [{dataset_suffix}] [{param_suffix}] 训练完成: {emb_path}")

                n_clusters_list = viz_params.get('n_clusters_list')
                cluster_method = viz_params.get('cluster_method', 'kmeans')
                cluster_params = viz_params.get('cluster_params') or {}
                if n_clusters_list:
                    scores = evaluate_silhouette_for_k(
                        emb_path, n_clusters_list, feature_col='features', seed=seed,
                        cluster_method=cluster_method, cluster_params=cluster_params,
                    )
                    for k, sil in sorted(scores.items()):
                        log.logger.info(f"  k={k} 轮廓系数: {sil:.4f}")
                    if scores:
                        best_k = max(scores, key=scores.get)
                        best_sil = scores[best_k]
                        log.logger.info(f"  最优 k={best_k}, 轮廓系数={best_sil:.4f}")
                        n_clusters = best_k
                        output_name = f"{output_name_base}_nc{best_k}"
                        explore_results.append((n_val, kind_name, best_k, best_sil, cnt))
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
                        log.logger.info(f"viz [{kind_name}] [{dataset_suffix}] 已保存: {out_path}, 轮廓系数: {sil_score:.4f}, 好友关系数: {cnt}")
                except Exception as e:
                    log.logger.warning(f"viz [{kind_name}] [{dataset_suffix}] 失败: {e}")

    # 输出 min_friend_cnt vs 最优轮廓系数 对比表，便于分析不同最少好友数下的训练效果
    if explore_results:
        log.logger.info("")
        log.logger.info("========== 探索结果：min_friend_cnt vs 最优轮廓系数 ==========")
        log.logger.info("min_friend_cnt | kind   | best_k | silhouette | user_cnt")
        log.logger.info("-" * 55)
        for n_val, kind_name, best_k, best_sil, user_cnt in explore_results:
            log.logger.info(f"{n_val:>14} | {kind_name:<6} | {best_k:>6} | {best_sil:>10.4f} | {user_cnt}")
        log.logger.info("")


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', type=str, default='potential_friend', help='配置目录名')
    parser.add_argument('--dt', type=str, default=None, help='数据截止日期（从 Doris 读时必填）')
    parser.add_argument('--sample_days', type=int, default=None)
    parser.add_argument('--data_path', type=str, default=None, help='本地数据路径，用于测试')
    parser.add_argument('--kinds', type=str, default='friend', help='kind 列表，逗号分隔')
    return parser.parse_args()


if __name__ == '__main__':
    log.init_logger('spark')
    args = _parse_args()
    kinds = [s.strip() for s in args.kinds.split(',')] if args.kinds else ['friend']
    log.logger.info(f"potential_friend_multi_dataset: iteration={args.iteration}, dt={args.dt}, kinds={kinds}")
    run(args.iteration, args.dt, args.sample_days, args.data_path, kinds)
