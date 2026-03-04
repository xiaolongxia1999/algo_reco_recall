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
    df = df.select(col)
    item_sequences = df.rdd.map(lambda row: row[col]).collect()
    n2v_params['seed'] = int(seed)
    vectors = train(item_sequences, n2v_params)

    vec_list = [(k, v.tolist()) for k,v in vectors.items()]
    df_vec = df.sparkSession.sparkContext.parallelize(vec_list).toDF(output_cols)
    save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors', 'item_vec_n2v')
    df_vec.write.format('parquet').mode('overwrite').save(save_path)
    print(f"train node2vec done! save path: {save_path}")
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

