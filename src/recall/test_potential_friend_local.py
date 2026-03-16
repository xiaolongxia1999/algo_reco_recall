# -*- coding: utf-8 -*-
"""
本地测试：用 pandas 读 Excel，不依赖 Spark，验证 Node2Vec + 可视化流程
"""
import os
import os.path as osp
import numpy as np
import pandas as pd

from conf.system import PathConfig
from utils import common_util
from recall.core.word2vec import node2vec_graph_from_edges_pandas
from recall.core.embedding_viz import visualize_embeddings


# 目标轮廓系数 -> (簇间距 sep, 簇内标准差 std)，10000 点 10 簇时测得
_SILHOUETTE_PARAMS = {
    0.15: (4.5, 0.8),
    0.2: (4.0, 0.6),
    0.3: (7.0, 0.8),
    0.5: (5.0, 0.35),
    0.7: (6.5, 0.25),
    0.9: (12.0, 0.15),
}


def gen_synthetic_embeddings(n_points=10000, n_clusters=10, dim=32, sep=None, std=None, target_silhouette=None, seed=42):
    """
    生成轮廓系数约 target_silhouette 的合成 embedding 数据。
    sep/std 优先；若未指定则按 target_silhouette 从 _SILHOUETTE_PARAMS 查表。
    """
    if sep is None or std is None:
        target = target_silhouette if target_silhouette is not None else 0.7
        sep, std = _SILHOUETTE_PARAMS.get(target, (6.5, 0.25))

    rng = np.random.default_rng(seed)
    n_per_cluster = n_points // n_clusters
    points_per_cluster = [n_per_cluster] * n_clusters
    points_per_cluster[0] += n_points - n_per_cluster * n_clusters

    cluster_centers = np.zeros((n_clusters, dim))
    for i in range(n_clusters):
        cluster_centers[i, 0] = i * sep

    X_list = []
    ids = []
    for k in range(n_clusters):
        n_k = points_per_cluster[k]
        X_k = cluster_centers[k] + rng.standard_normal((n_k, dim)) * std
        X_list.append(X_k)
        ids.extend([f"c{k}_{i}" for i in range(n_k)])

    X = np.vstack(X_list).astype(np.float32)
    df = pd.DataFrame({
        'node_id': ids,
        'features': X.tolist(),
    })
    return df


def run_silhouette_demo():
    """构造轮廓系数约 0.15. 0.2, 0.3, 0.5, 0.7, 0.9 的 10000 个点并分别可视化"""
    biz_name = 'okey'
    seed = 1024
    targets = [0.15, 0.2, 0.3, 0.5, 0.7, 0.9]

    for target in targets:
        sep, std = _SILHOUETTE_PARAMS[target]
        output_name = f'synthetic_silhouette_{str(target).replace(".", "")}'
        print(f"生成轮廓系数 ~{target} 的 10000 个点 (sep={sep}, std={std})...")

        df = gen_synthetic_embeddings(n_points=10000, n_clusters=10, dim=32, sep=sep, std=std, seed=seed)

        out_dir = osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors', output_name)
        os.makedirs(out_dir, exist_ok=True)
        df.to_parquet(osp.join(out_dir, 'part-00000.parquet'), index=False)

        out = visualize_embeddings(
            out_dir,
            id_col='node_id',
            feature_col='features',
            biz_name=biz_name,
            iteration='test',
            output_name=output_name,
            n_clusters=10,
            seed=seed,
        )
        if out:
            out_path, sil_score = out
            print(f"  [{target}] 已保存: {out_path}, 轮廓系数: {sil_score:.4f}")
        else:
            print(f"  [{target}] 可视化失败或跳过")


def main():
    data_path = osp.join(PathConfig.ROOT_DIR, 'data', 'okey', '好友数据.xlsx')
    if not osp.exists(data_path):
        print(f"文件不存在: {data_path}")
        return

    cfg_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', 'potential_friend', 'train.yaml')
    cfg = common_util.read_yml_as_dict(cfg_path)
    n2v_params = cfg.get('node2vec', {})
    n2v_params = {**n2v_params, 'workers': 1}  # 本地测试避免并行进程
    seed = cfg.get('seed', 1024)
    biz_name = 'okey'

    print(f"读取: {data_path}")
    pdf = pd.read_excel(data_path)
    print(f"行数: {len(pdf)}, 列: {pdf.columns.tolist()}")

    for kind_name in ('gift', 'mic'):
        pdf_kind = pdf[pdf['kind'] == kind_name]
        if pdf_kind.empty:
            print(f"kind={kind_name} 无数据，跳过")
            continue
        print(f"kind={kind_name} 数据量: {len(pdf_kind)}")

        output_name = f'potential_friend_n2v_{kind_name}'
        emb_path = node2vec_graph_from_edges_pandas(
            pdf_kind,
            u_col='user_id',
            v_col='friend_id',
            weight_col='weight',
            n2v_params=n2v_params,
            output_cols=['node_id', 'features'],
            biz_name=biz_name,
            output_name=output_name,
            seed=seed,
        )
        print(f"embedding [{kind_name}] 已保存: {emb_path}")

        out = visualize_embeddings(
            emb_path,
            id_col='node_id',
            feature_col='features',
            biz_name=biz_name,
            iteration='potential_friend',
            output_name=output_name,
            seed=seed,
        )
        if out:
            out_path, sil_score = out
            print(f"可视化 [{kind_name}] 已保存: {out_path}, 轮廓系数: {sil_score:.4f}")
        else:
            print(f"可视化 [{kind_name}] 失败或跳过")


if __name__ == '__main__':
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == '--silhouette':
        run_silhouette_demo()
    else:
        main()
