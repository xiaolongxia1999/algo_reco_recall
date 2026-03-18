# -*- coding: utf-8 -*-
"""
Node2Vec embedding 可视化：降维到 2D，评估聚类质量（轮廓系数）
支持 PCA、t-SNE、UMAP 三种降维方式
支持多种聚类：kmeans、agglomerative、spectral、dbscan，便于对比
"""
import os
import os.path as osp
import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.manifold import TSNE
from sklearn.cluster import KMeans, AgglomerativeClustering, SpectralClustering, DBSCAN
from sklearn.metrics import silhouette_score

from conf.system import PathConfig


def _cluster(X, method='kmeans', n_clusters=None, seed=42, **kwargs):
    """
    对 embedding 做聚类，返回 labels。
    :param X: (n_samples, n_features)
    :param method: kmeans | agglomerative | spectral | dbscan
    :param n_clusters: k（kmeans/agglomerative/spectral 需要；dbscan 忽略）
    :param seed: 随机种子
    :param kwargs: 如 dbscan 的 eps, min_samples；spectral 的 affinity 等
    :return: labels, 其中 dbscan 的噪声点为 -1
    """
    n = len(X)
    method = (method or 'kmeans').lower()

    if method == 'kmeans':
        k = n_clusters or max(2, min(8, n // 2))
        m = KMeans(n_clusters=k, random_state=seed, n_init=10, **kwargs)
        return m.fit_predict(X)

    if method == 'agglomerative':
        k = n_clusters or max(2, min(8, n // 2))
        m = AgglomerativeClustering(n_clusters=k, **kwargs)
        return m.fit_predict(X)

    if method == 'spectral':
        k = n_clusters or max(2, min(8, n // 2))
        # 样本多时用 nearest_neighbors 避免 O(n^2) 相似度矩阵；可通过 cluster_params.affinity 覆盖
        aff = kwargs.pop('affinity', None) or ('nearest_neighbors' if n > 2000 else 'rbf')
        m = SpectralClustering(n_clusters=k, affinity=aff, random_state=seed, **kwargs)
        return m.fit_predict(X)

    if method == 'dbscan':
        eps = kwargs.get('eps', 0.5)
        min_samples = kwargs.get('min_samples', 5)
        m = DBSCAN(eps=eps, min_samples=min_samples, **kwargs)
        return m.fit_predict(X)

    # fallback
    k = n_clusters or max(2, min(8, n // 2))
    return KMeans(n_clusters=k, random_state=seed, n_init=10).fit_predict(X)


def _reduce_2d(X, method='pca', n_components=2, random_state=42, **kwargs):
    """降维到 2 维"""
    if method.lower() == 'pca':
        reducer = PCA(n_components=n_components, random_state=random_state)
        return reducer.fit_transform(X)
    elif method.lower() == 'tsne':
        perplexity = min(30, max(5, len(X) - 1))
        reducer = TSNE(n_components=n_components, random_state=random_state, perplexity=perplexity, **kwargs)
        return reducer.fit_transform(X)
    elif method.lower() == 'umap':
        try:
            import umap
            reducer = umap.UMAP(n_components=n_components, random_state=random_state, **kwargs)
            return reducer.fit_transform(X)
        except (ImportError, RuntimeError) as e:
            print(f"UMAP 降维跳过: {e}")
            return None
    return None


def evaluate_silhouette_for_k(emb_path, n_clusters_list, feature_col='features', seed=42,
                             cluster_method='kmeans', cluster_params=None):
    """
    对 embedding 在多个 k 下做聚类，返回各 k 的轮廓系数。
    :param emb_path: embedding parquet 路径（目录或文件）
    :param n_clusters_list: k 列表，如 [5, 10, 20]
    :param feature_col: 向量列名
    :param seed: 随机种子
    :param cluster_method: kmeans | agglomerative | spectral（dbscan 无 k，不参与搜参）
    :param cluster_params: 传给聚类的额外参数，如 spectral 的 affinity
    :return: {k: silhouette_score}
    """
    try:
        df = pd.read_parquet(emb_path)
    except Exception:
        return {}
    X = np.array(df[feature_col].tolist(), dtype=np.float32)
    if len(X) < 4:
        return {}

    n = len(X)
    scores = {}
    params = cluster_params or {}
    method = (cluster_method or 'kmeans').lower()
    if method == 'dbscan':
        return {}  # dbscan 无 k，不参与 k 搜参

    for k in n_clusters_list:
        k = int(k)
        if k < 2 or k >= n:
            continue
        labels = _cluster(X, method=method, n_clusters=k, seed=seed, **params)
        sil = silhouette_score(X, labels, sample_size=10000)
        scores[k] = sil
    return scores


def visualize_embeddings(emb_path, id_col='roomid', feature_col='features', biz_name='okey',
                        n_clusters=None, methods=('pca', 'tsne'), iteration='', output_name='embedding', seed=42,
                        cluster_method='kmeans', cluster_params=None):
    """
    读取 embedding parquet，降维可视化，计算轮廓系数。

    :param emb_path: embedding parquet 路径
    :param id_col: id 列名（user_col 或 item_col）
    :param feature_col: 向量列名
    :param biz_name: 业务名
    :param n_clusters: 聚类数（kmeans/agglomerative/spectral 需要；dbscan 忽略，用 cluster_params.eps）
    :param methods: 降维方法元组，默认 ('pca','tsne')；umap 在 ARM/M1 上可能与 numba 不兼容
    :param iteration: 迭代名，用于输出文件名区分版本
    :param output_name: 输出文件名前缀，如 ucf/icf/node2vec
    :param seed: 随机种子
    :param cluster_method: kmeans | agglomerative | spectral | dbscan
    :param cluster_params: 如 dbscan 的 eps, min_samples；spectral 的 affinity
    :return: (图片路径, 轮廓系数)，失败返回 None
    """
    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
    except ImportError:
        print("visualize_embeddings 需要 matplotlib，请执行: pip install matplotlib")
        return None

    df = pd.read_parquet(emb_path)
    X = np.array(df[feature_col].tolist(), dtype=np.float32)
    
    if len(X) < 4:
        print(f"样本数 {len(X)} 过少，跳过可视化")
        return None

    # 聚类
    n = len(X)
    method = (cluster_method or 'kmeans').lower()
    params = cluster_params or {}
    if method == 'dbscan':
        n_clusters = None  # dbscan 不指定 k
    elif n_clusters is None:
        n_clusters = max(2, min(int(np.sqrt(n / 2)), n // 2))
    labels = _cluster(X, method=method, n_clusters=n_clusters, seed=seed, **params)

    # 轮廓系数（在原始高维空间计算；dbscan 噪声点 -1 排除）
    mask = labels >= 0
    n_clusters_actual = len(np.unique(labels[mask])) if mask.any() else 0
    if mask.sum() < 2 or n_clusters_actual < 2:
        print(f"[embedding viz] 聚类有效点数不足，跳过")
        return None
    sil_score = silhouette_score(X[mask], labels[mask])
    print(f"[embedding viz] 轮廓系数 (Silhouette): {sil_score:.4f}, 聚类方法={method}, 聚类数={n_clusters_actual}")

    # 降维并绘图（UMAP 在 ARM/M1 上可能与 numba 不兼容，默认仅用 pca+tsne）
    valid_methods = []
    results_2d = []
    for m in methods:
        if m.lower() not in ('pca', 'tsne', 'umap'):
            continue
        X_2d = _reduce_2d(X, method=m.lower(), random_state=seed)
        if X_2d is not None:
            valid_methods.append(m.lower())
            results_2d.append(X_2d)
    if not valid_methods:
        valid_methods = ['pca']
        results_2d = [_reduce_2d(X, method='pca', random_state=seed)]

    fig, axes = plt.subplots(1, len(valid_methods), figsize=(5 * len(valid_methods), 5))
    if len(valid_methods) == 1:
        axes = [axes]

    for idx, (red_method, X_2d) in enumerate(zip(valid_methods, results_2d)):
        ax = axes[idx]
        ax.scatter(X_2d[:, 0], X_2d[:, 1], c=labels, cmap='tab10', alpha=0.6, s=20)
        ax.set_title(f'{red_method.upper()} (Silhouette={sil_score:.3f})')
        ax.set_xlabel('Dim 1')
        ax.set_ylabel('Dim 2')

    plt.tight_layout()
    subdir = iteration if iteration else 'default'
    out_dir = osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'embedding_viz', subdir)
    os.makedirs(out_dir, exist_ok=True)
    out_path = osp.join(out_dir, f'{output_name}_2d.png')
    plt.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"[embedding viz] 可视化已保存: {out_path}, 轮廓系数: {sil_score:.4f}, 聚类数: {n_clusters_actual}")
    return out_path, sil_score
