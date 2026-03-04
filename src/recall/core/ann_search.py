# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 11:13
@Description: ann search.
"""
import os.path
import os.path as osp
import sys
import math

import faiss
import numpy as np
import pandas as pd
from pyspark.sql.functions import pandas_udf, PandasUDFType
from pyspark.sql import types as T
from pyspark.sql import functions as F
from utils.time_util import timing

from conf.system import PathConfig

@timing
def distribute_ann_search_faiss(df, top_n, id_col, recall_partition, feature_col='features',
                                similar_id_col='similar_ids', similar_score_col='similar_scores',
                                l2_normalize=True, partitions=20, spark=None, biz_name=None):
    """
    向量获取最近邻，user向量获取相似用户, item向量获取相似物品
    :return:
    """

    # top_n = 10                        # 最相近的topN个向量
    # partitions = 20                      # 随机分区数,即faiss分区索引
    # id_col = 'user_id'
    # feature_col = 'features'         # 向量列,元素格式:array<float>
    # similar_id_col = 'similar_ids'   # 返回结果列:相似id列表
    # similar_score_col = 'similar_scores'    # 返回结果列:相似id列表，对应相似分
    # l2_normalize = True
    # recall_partition = 'ucf'

    # row_num, vec_dim = 3000000, 10   # 目前支持(300万,10), 20min
    # df = build_data(spark, row_num, vec_dim, cols=[id_col, feature_col])

    if isinstance(df, str):
        if not os.path.exists(df):
            raise Exception(f'not exists input data path: {df}')
        df = spark.read.parquet(df)

    @F.udf(returnType='array<float>')
    def l2(arr):
        norm = math.sqrt(sum(x ** 2 for x in arr))
        # 如果范数为零，则返回原始数组
        if norm == 0:
            return arr
        # 否则将每个元素除以范数
        return [x / norm for x in arr]

    if l2_normalize:
        df = df.withColumn(feature_col, l2(feature_col))

    # 构建索引
    vectors_local = df.select(id_col, feature_col).collect()
    ids = [row[id_col] for row in vectors_local]
    vectors = np.array([row.features for row in vectors_local], dtype='float32')

    dimension = vectors.shape[1]
    index = faiss.IndexFlatIP(dimension)
    index.add(vectors)
    print("build index succeed!")

    # faiss向量序列化
    index_bytes = faiss.serialize_index(index).tobytes()  # 序列化索引
    vectors_bytes = vectors.tobytes()
    ids_broadcast = df.sparkSession.sparkContext.broadcast(ids)
    print(f"index memory size: {sys.getsizeof(vectors_bytes)/1024**2:.1f}MB")

    id_dtype = df.schema[id_col].dataType
    schema = T.StructType([
        T.StructField(id_col, id_dtype),
        T.StructField(similar_id_col, id_dtype),
        T.StructField(similar_score_col, T.FloatType()),
        T.StructField("rank", T.IntegerType())
    ])

    df = df.withColumn('partition', F.hash(id_col) % partitions)
    df = df.withColumn('partition', F.abs(F.col('partition').cast('int')))

    def find_similar(pdf):
        # 在Executor端重建索引
        index = faiss.deserialize_index(
            np.frombuffer(index_bytes, dtype='uint8')
        )
        ids = ids_broadcast.value

        searched = 0
        batch_size = 10000
        id_list, sim_id_list, sim_score_list= [], [], []
        rank_list = []
        while searched <= pdf.shape[0]:
            vecs = pdf[feature_col].iloc[searched: searched+batch_size].values.tolist()
            D, I = index.search(np.array(vecs), top_n + 1)
            for i in range(len(D)):
                sim_id = [ids[j] for j in I[i][1:]]   # 排除自己
                sim_id_list.extend(sim_id)
                sim_score_list.extend(D[i][1:])
                id_val = pdf.iloc[searched + i][id_col]
                id_list.extend([id_val] * len(sim_id))
                rank_list.extend([i+1 for i in range(len(sim_id))])
            searched += batch_size

        return pd.DataFrame({
            id_col: id_list,
            similar_id_col: sim_id_list,
            similar_score_col: sim_score_list,
            'rank': rank_list
        })

    # schema = f'{id_col} bigint,{similar_id_col} bigint,{similar_score_col} double,rank bigint'
    # df1 = df.groupby("partition").applyInPandas(find_similar, schema=schema)

    # 查找topN相似embedding
    find_similar_udf = pandas_udf(schema, PandasUDFType.GROUPED_MAP)(find_similar)

    result_df = df.groupby("partition").apply(find_similar_udf)
    save_path = osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'similar_candidate', f'{recall_partition}')
    result_df.write.mode('overwrite').parquet(save_path)
    print(f"find nearest {top_n} candidates for {recall_partition} done! saved: [{save_path}] ")
    return save_path
