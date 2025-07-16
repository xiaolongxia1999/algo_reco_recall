# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 19:53
@Description: 
"""
import os.path as osp
import sys
import math
import json
from collections import defaultdict

import faiss
import numpy as np
import pandas as pd
from pyspark.sql.functions import pandas_udf, PandasUDFType
from pyspark.sql import types as T
from pyspark.sql import functions as F
from utils.time_util import timing

from spark_util import _init_spark
from recall.als import get_user_item_embedding
from recall.ann_search import distribute_ann_search_faiss
from recall.ucf import ucf
from recall.icf import icf
from conf.system import PathConfig

def build_data(spark, row_num, vec_dim, cols):
    id_col, vec_col = tuple(cols)
    arr = np.random.random(row_num * vec_dim).reshape((row_num, vec_dim)).tolist()

    ids = np.random.randint(0, row_num, row_num).astype(str).tolist()
    arr1 = list(zip(ids, arr))
    df = spark.sparkContext.parallelize(arr1).toDF(cols)
    df = df.withColumn(id_col, F.col(id_col).cast('string'))
    print("schema")
    df.printSchema()
    return df


def merge_recall_routes(result_paths, cols, spark):
    """
    各路召回union，注意不是真正的融合（如去重、蛇形融合）
    :param df_recall_list:
    :param cols:
    :return:
    """
    df_recall_list = []
    for path in result_paths:
        df = spark.read.parquet(path).select(cols)
        df_recall_list.append(df)
    if len(df_recall_list) == 0:
        raise ValueError(f'empty result, currently {len(df_recall_list)} recall routes')
    df_recall = df_recall_list[0]
    for df in df_recall_list[1:]:
        df_recall = df_recall.union(df)
    return df_recall


def _save(df, cols, table, mode='overwrite'):
    df.select(cols).write.mode(mode).saveAsTable(table)
    print(f"save to table `{table}` succeed!")


def _read_config(iteration):
    from utils import common_util
    cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    config = common_util.read_yml_as_dict(cf_path)
    return config


def pipeline():
    output_cols = ['dt', 'user_id', 'post_list', 'recall_partition', 'create_time', 'update_time']
    table =
    spark = _init_spark()

    df_behavior =

    u_emb_path, i_emb_path = get_user_item_embedding(input_df, user_col, item_col, weights, rank=10, max_iter=1, reg_param=0.01,
                            test_ratio=0.05, rating_col="rating", cold_start_strategy="drop")

    u_similar_path = distribute_ann_search_faiss(df, top_n, id_col, feature_col, similar_id_col, similar_score_col, recall_partition)
    i_similar_path = distribute_ann_search_faiss(df, top_n, id_col, feature_col, similar_id_col, similar_score_col, recall_partition)


    ucf_save_path = ucf(df_behavior, u_emb_path)

    icf_save_path = icf(df_behavior, i_emb_path)

    df_recall_result_paths = [ucf_save_path, icf_save_path]

    df_merge = merge_recall_routes(df_recall_result_paths, output_cols, spark)

    _save(df_merge, output_cols, table, mode='overwrite')

if __name__ == '__main__':

    # 计算相似度
    distribute_ann_search_faiss()

    # 召回pipeline
    pipeline()

    # 计算ucf召回列表

    """
    300万id, 10维向量, 耗时19min43s
    """
