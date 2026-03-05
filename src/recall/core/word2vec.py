# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/15 19:52
@Description:  node2vec训练
"""

import os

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

