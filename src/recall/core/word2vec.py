# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/15 19:52
@Description:  node2vec训练
"""

import os

import numpy as np
from gensim.models import Word2Vec
from conf.system import PathConfig


def train(item_sequences, w2v_params):
    model = Word2Vec(sentences=item_sequences,**w2v_params)
    vectors = {item: model.wv[item] for item in model.wv.index_to_key}
    return vectors


def n2v(df, col, n2v_params, output_cols, biz_name, seed=1024):
    """原方法：基于序列的 Word2Vec（Item2Vec 风格），将用户行为序列直接作为句子训练"""
    df = df.select(col)
    item_sequences = df.rdd.map(lambda row: row[col]).collect()
    n2v_params['seed'] = int(seed)
    vectors = train(item_sequences, n2v_params)

    vec_list = [(k, v.tolist()) for k, v in vectors.items()]
    df_vec = df.sparkSession.sparkContext.parallelize(vec_list).toDF(output_cols)
    save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors', 'item_vec_n2v')
    df_vec.write.format('parquet').mode('overwrite').save(save_path)
    print(f"train node2vec done! save path: {save_path}")
    return save_path


def _build_graph_from_sequences(item_sequences, directed=False):
    """
    从用户行为序列构建 item 共现图。
    序列 [a,b,c] 生成边 (a,b), (b,c)，边权为共现次数。
    """
    import networkx as nx
    from collections import defaultdict

    edge_weights = defaultdict(float)
    for seq in item_sequences:
        if seq is None or len(seq) < 2:
            continue
        seq = [str(x) for x in seq]
        for i in range(len(seq) - 1):
            u, v = seq[i], seq[i + 1]
            if u != v:
                edge_weights[(u, v)] += 1.0
                if not directed:
                    edge_weights[(v, u)] += 1.0

    G = nx.Graph() if not directed else nx.DiGraph()
    for (u, v), w in edge_weights.items():
        if G.has_edge(u, v):
            G[u][v]['weight'] += w
        else:
            G.add_edge(u, v, weight=w)
    return G


def node2vec_graph(df, col, n2v_params, output_cols, biz_name, seed=1024):
    """
    标准 Node2Vec 算法：从行为序列构建 item 图 -> 有偏随机游走 -> Skip-Gram 训练 embedding。
    需要安装: pip install node2vec networkx

    配置参数（n2v_params）:
        vector_size: 向量维度，对应 dimensions
        window: Skip-Gram 窗口
        min_count: 最小词频
        workers: 并行数
        epochs: Word2Vec 训练轮数
        walk_length: 每条游走长度（默认 80）
        num_walks: 每个节点游走次数（默认 10）
        p: return 参数，控制回到上一节点概率（默认 1）
        q: in-out 参数，控制 BFS/DFS 倾向（默认 1）
    """
    try:
        from node2vec import Node2Vec
    except ImportError as e:
        raise ImportError(
            "node2vec_graph 需要 node2vec 和 networkx，请执行: pip install node2vec networkx"
        ) from e

    df = df.select(col)
    item_sequences = df.rdd.map(lambda row: row[col]).collect()

    G = _build_graph_from_sequences(item_sequences, directed=False)
    if G.number_of_nodes() == 0:
        raise ValueError("从行为序列构建的图为空，请检查数据")

    # 参数映射：兼容现有 node2vec 配置
    dimensions = int(n2v_params.get('vector_size', 8))
    walk_length = int(n2v_params.get('walk_length', 80))
    num_walks = int(n2v_params.get('num_walks', 10))
    p = float(n2v_params.get('p', 1.0))
    q = float(n2v_params.get('q', 1.0))
    workers = int(n2v_params.get('workers', 4))
    window = int(n2v_params.get('window', 10))
    min_count = int(n2v_params.get('min_count', 1))
    epochs = int(n2v_params.get('epochs', 1))

    n2v_model = Node2Vec(
        G,
        dimensions=dimensions,
        walk_length=walk_length,
        num_walks=num_walks,
        p=p,
        q=q,
        workers=workers,
        seed=int(seed),
        quiet=True,
    )
    model = n2v_model.fit(window=window, min_count=min_count, epochs=epochs, seed=int(seed))

    # 提取 embedding，格式与 n2v 一致
    vectors = {str(node): model.wv[node].tolist() for node in model.wv.index_to_key}
    vec_list = [(k, v) for k, v in vectors.items()]

    df_vec = df.sparkSession.sparkContext.parallelize(vec_list).toDF(output_cols)
    save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors', 'item_vec_node2vec')
    df_vec.write.format('parquet').mode('overwrite').save(save_path)
    print(f"train node2vec (graph) done! save path: {save_path}")
    return save_path


def node2vec_graph_from_edges(df, u_col='user_id', v_col='friend_id', weight_col='weight',
                              n2v_params=None, output_cols=None, biz_name='okey', output_name='potential_friend_n2v',
                              seed=1024):
    """
    从边列表构建有向加权图，运行 Node2Vec 训练 embedding。
    适用于 sample_potential_friend_d 等 (user_id, friend_id, weight) 格式数据。

    :param df: Spark DataFrame，需含 u_col, v_col, weight_col
    :param u_col: 源节点列名
    :param v_col: 目标节点列名
    :param weight_col: 边权重列名
    :param n2v_params: node2vec 参数字典
    :param output_cols: 输出列 [id_col, 'features']，默认 ['node_id', 'features']
    :param biz_name: 业务名
    :param output_name: 输出子目录名
    :param seed: 随机种子
    :return: embedding parquet 保存路径
    """
    try:
        from node2vec import Node2Vec
        import networkx as nx
    except ImportError as e:
        raise ImportError(
            "node2vec_graph_from_edges 需要 node2vec 和 networkx，请执行: pip install node2vec networkx"
        ) from e

    n2v_params = n2v_params or {}
    output_cols = output_cols or ['node_id', 'features']

    # 收集边数据（可转为 pandas 或 collect）
    pdf = df.select(u_col, v_col, weight_col).toPandas()
    if pdf.empty:
        raise ValueError("边列表为空，请检查数据")

    G = nx.DiGraph()
    for _, row in pdf.iterrows():
        u, v, w = str(row[u_col]), str(row[v_col]), float(row[weight_col])
        if u != v and w > 0:
            if G.has_edge(u, v):
                G[u][v]['weight'] += w
            else:
                G.add_edge(u, v, weight=w)

    if G.number_of_nodes() == 0:
        raise ValueError("从边列表构建的图为空，请检查数据")

    dimensions = int(n2v_params.get('vector_size', 32))
    walk_length = int(n2v_params.get('walk_length', 80))
    num_walks = int(n2v_params.get('num_walks', 10))
    p = float(n2v_params.get('p', 1.0))
    q = float(n2v_params.get('q', 1.0))
    workers = int(n2v_params.get('workers', 4))
    window = int(n2v_params.get('window', 10))
    min_count = int(n2v_params.get('min_count', 1))
    epochs = int(n2v_params.get('epochs', 10))

    n2v_model = Node2Vec(
        G,
        dimensions=dimensions,
        walk_length=walk_length,
        num_walks=num_walks,
        p=p,
        q=q,
        workers=workers,
        seed=int(seed),
        quiet=True,
        weight_key='weight',
    )
    print(f"构建图完成")
    model = n2v_model.fit(window=window, min_count=min_count, epochs=epochs, seed=int(seed))
    print(f"训练完成")

    vectors = {}
    for node in model.wv.index_to_key:
        v = np.array(model.wv[node], dtype=np.float32)
        norm = np.linalg.norm(v)
        if norm > 1e-8:
            v = v / norm
        vectors[str(node)] = v.tolist()
    vec_list = [(k, v) for k, v in vectors.items()]

    spark = df.sparkSession
    df_vec = spark.sparkContext.parallelize(vec_list).toDF(output_cols)
    save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors', output_name)
    df_vec.write.format('parquet').mode('overwrite').save(save_path)
    print(f"训练保存成功,train node2vec (from edges) done! save path: {save_path}")
    return save_path


def node2vec_graph_from_edges_pandas(pdf, u_col='user_id', v_col='friend_id', weight_col='weight',
                                     n2v_params=None, output_cols=None, biz_name='okey', output_name='potential_friend_n2v',
                                     seed=1024):
    """
    从 pandas 边列表构建有向加权图，运行 Node2Vec。不依赖 Spark，用于本地测试。
    """
    try:
        from node2vec import Node2Vec
        import networkx as nx
        import pandas as pd
    except ImportError as e:
        raise ImportError("需要 node2vec、networkx、pandas") from e

    n2v_params = n2v_params or {}
    output_cols = output_cols or ['node_id', 'features']

    if pdf.empty:
        raise ValueError("边列表为空")
    for c in [u_col, v_col, weight_col]:
        if c not in pdf.columns:
            raise ValueError(f"缺少列 {c}")

    G = nx.DiGraph()
    for _, row in pdf.iterrows():
        u, v, w = str(row[u_col]), str(row[v_col]), float(row[weight_col])
        if u != v and w > 0:
            if G.has_edge(u, v):
                G[u][v]['weight'] += w
            else:
                G.add_edge(u, v, weight=w)

    if G.number_of_nodes() == 0:
        raise ValueError("图为空")

    dimensions = int(n2v_params.get('vector_size', 32))
    walk_length = int(n2v_params.get('walk_length', 80))
    num_walks = int(n2v_params.get('num_walks', 10))
    p = float(n2v_params.get('p', 1.0))
    q = float(n2v_params.get('q', 1.0))
    workers = int(n2v_params.get('workers', 4))
    window = int(n2v_params.get('window', 10))
    min_count = int(n2v_params.get('min_count', 1))
    epochs = int(n2v_params.get('epochs', 10))

    n2v_model = Node2Vec(
        G, dimensions=dimensions, walk_length=walk_length, num_walks=num_walks,
        p=p, q=q, workers=workers, seed=int(seed), quiet=True, weight_key='weight',
    )
    model = n2v_model.fit(window=window, min_count=min_count, epochs=epochs, seed=int(seed))

    vectors = {}
    for node in model.wv.index_to_key:
        v = np.array(model.wv[node], dtype=np.float32)
        norm = np.linalg.norm(v)
        if norm > 1e-8:
            v = v / norm
        vectors[str(node)] = v.tolist()
    out_df = pd.DataFrame([(k, v) for k, v in vectors.items()], columns=output_cols)

    save_dir = os.path.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors', output_name)
    os.makedirs(save_dir, exist_ok=True)
    save_path = os.path.join(save_dir, 'part-00000.parquet')
    out_df.to_parquet(save_path, index=False)
    print(f"train node2vec (from edges, pandas) done! save path: {save_path}")
    return save_dir


if __name__ == '__main__':
    from spark_util import _init_spark
    spark = _init_spark()

    item_sequences = [[1,2,3], [2,7], [3,1,9]]
    col = 'user_history'

    from utils.common_util import read_yml_as_dict
    iteration = 'recall_als_2507'
    path = os.path.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    w2v_params = read_yml_as_dict(path)['word2vec']

    df = spark.sparkContext.parallelize(item_sequences).map(lambda x: [x]).toDF([col])

    output_cols = ['item_id', 'features']
    save_path = '/tmp/w2v_o.parquet'
    n2v(df, col, w2v_params, output_cols, save_path)

