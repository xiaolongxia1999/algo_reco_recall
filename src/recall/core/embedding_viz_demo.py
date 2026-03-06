#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
embedding_viz 演示：生成 demo 数据并运行可视化
"""
import os
import sys
import numpy as np
import pandas as pd

# 确保项目根目录在 path 中
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'src'))

from conf.system import PathConfig


def make_demo_embeddings(n_samples=300, n_dim=8, n_clusters=5, seed=42):
    """生成带明显聚类的 demo embedding（聚类中心间距大，噪声小）"""
    np.random.seed(seed)
    centroids = np.random.randn(n_clusters, n_dim) * 3  # 中心间距更大
    labels_true = np.repeat(np.arange(n_clusters), n_samples // n_clusters)
    if len(labels_true) < n_samples:
        labels_true = np.concatenate([labels_true, np.full(n_samples - len(labels_true), 0)])
    X = centroids[labels_true] + np.random.randn(n_samples, n_dim) * 0.3  # 簇内更紧
    ids = [f"item_{i}" for i in range(n_samples)]
    return ids, X, labels_true


def run_demo():
    biz_name = 'okey'
    demo_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'middle', 'embedding_viz', 'demo_embeddings.parquet')
    os.makedirs(os.path.dirname(demo_path), exist_ok=True)

    # 生成 demo 数据
    ids, X, _ = make_demo_embeddings(n_samples=300, n_dim=8, n_clusters=5)
    df = pd.DataFrame({
        'roomid': ids,
        'features': list(X.astype(np.float32))
    })
    df.to_parquet(demo_path, index=False)
    print(f"Demo 数据已保存: {demo_path}, shape={df.shape}")

    # 运行可视化（UMAP 在某些环境下可能失败，用 pca+tsne 保证可运行）
    from recall.core.embedding_viz import visualize_embeddings
    out = visualize_embeddings(
        demo_path,
        id_col='roomid',
        feature_col='features',
        biz_name=biz_name,
        iteration='demo',
        output_name='node2vec',
        seed=42,
        n_clusters=5,  # 与 make_demo_embeddings 的 n_clusters 一致
        methods=('pca', 'tsne'),  # 保证可运行；umap 在某些环境可能失败
    )
    if out:
        out_path, sil_score = out
        print(f"可视化完成: {out_path}, 轮廓系数: {sil_score:.4f}")
        return out_path
    return None


if __name__ == '__main__':
    run_demo()
