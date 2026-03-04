# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 09:47
@Description: ICF(Item-based Collabration Filter)
"""

import os
import json
from collections import defaultdict

import pandas as pd
from pyspark.sql import functions as F

from conf.system import PathConfig
from utils.common_util import compress_to_gzip_base64


def icf(df_behavior, dt, id_col, behave_col, rating_col, time_col, item_id_col, output_col, limit, ann_search_path, recall_partition='icf', recent_n=20,
        similar_id_col='similar_ids', similar_score_col='similar_scores', biz_name=None):
    """
    todo: 补充注释
    Args:
        df_behavior:
        dt:
        id_col:
        behave_col:
        rating_col:
        time_col:
        item_id_col:
        output_col:
        limit:
        ann_search_path:
        recall_partition:
        recent_n:
        similar_id_col:
        similar_score_col:

    Returns:

    """

    # dt = '2025-07-01'
    # id_col = 'user_id'
    # item_id_col = 'item_id'
    # behave_col = 'item_list'
    # time_col = 'exposure_timestamp'  # 曝光时间
    # rating_col = 'ratings'
    # similar_id_col = 'similar_ids'  # 返回结果列:相似id列表
    # similar_score_col = 'similar_scores'  # 返回结果列:相似id列表，对应相似分
    # recall_partition = 'icf'
    #
    # limit = 100  # 最多召回数
    # recent_n = 20  # 最近的N条行为
    # output_col = 'post_list'  # 召回结果, json格式，例如: {'item1': score1, 'item2': score2, ..., 'itemN': scoreN}
    #
    spark = df_behavior.sparkSession

    # [user_id, item_list, ratings, expo_time_col]
    # df_behavior = ...
    # [user_id, similar_ids, similar_scores]
    df_similar = spark.read.parquet(ann_search_path)

    df_similar = df_similar.groupby(item_id_col).agg(
        F.collect_list(similar_id_col).alias(similar_id_col),
        F.collect_list(similar_score_col).alias(similar_score_col),
    )

    def recent_behavior_history(df, n):
        @F.udf(returnType='array<int>')
        def get_recent_index(time_list, n):
            return [idx for idx, _time in sorted(enumerate(time_list), key=lambda x: x[1], reverse=True)[:n]]

        def get_recent_element(elements, indice):
            return [elements[idx] for idx in indice]

        udf1 = F.udf(get_recent_element, returnType='array<string>')
        udf2 = F.udf(get_recent_element, returnType='array<float>')

        df = df.withColumn('indice', get_recent_index(F.col(time_col), F.lit(n)))
        df = df.withColumn(behave_col, udf1(F.col(behave_col), F.col('indice')))
        df = df.withColumn(rating_col, udf2(F.col(rating_col), F.col('indice')))
        return df.drop('indice', time_col)

    df_behavior_latest = recent_behavior_history(df_behavior, recent_n)

    @F.udf(returnType='map<string, float>')
    def _zip(arr1, arr2):
        return dict(zip(arr1, arr2))

    df_behavior_zip = df_behavior_latest.withColumn('dic', _zip(behave_col, rating_col))
    # todo: 上述可以用窗口函数,按时间降序,取topN
    # todo: 可能需要去重(但不去重也可以,情况可能不严重。)
    df_behavior_explode = df_behavior_zip.select(
        id_col, F.explode('dic').alias(item_id_col, rating_col)
    )

    df_joined = (df_behavior_explode.join(df_similar, on=item_id_col, how='left')
                 .drop(df_similar[item_id_col]))

    def calc_score(pdf):
        id_val = str(pdf.iloc[0][id_col])
        dic_score = defaultdict(lambda: [0.0, 0.0])
        for idx, row in pdf.iterrows():
            rating = row[rating_col]
            similar_items = row[similar_id_col]
            similar_scores = row[similar_score_col]

            if similar_items is None or similar_scores is None:
                similar_items = []
                similar_scores = []
            dic = dict(zip(similar_items, similar_scores))
            for k, v in dic.items():
                dic_score[k][0] += rating * v
                dic_score[k][1] += v

        recall_score = {}
        for item_id in dic_score:
            recall_score[item_id] = float(dic_score[item_id][0] / dic_score[item_id][1])

        trunc_map = sorted(recall_score.items(), key=lambda x: x[1], reverse=True)[:limit]
        trunc_map = [(int(k), round(v, 2)) for k, v in trunc_map]  # 保留2位小数,防止占存储过大
        json_str = json.dumps(dict(trunc_map))
        compressed = compress_to_gzip_base64(json_str)
        pdf_res = pd.DataFrame([{id_col: id_val, output_col: compressed}])
        return pdf_res

    schema = f"{id_col} string,{output_col} string"
    df_res = df_joined.groupby(id_col).applyInPandas(calc_score, schema)

    # 召回路、创建、修改时间
    df_res = df_res.withColumn('recall_partition', F.lit(recall_partition))
    df_res = df_res.withColumn('dt', F.lit(dt))
    for c in ['create_time', 'update_time']:
        df_res = df_res.withColumn(c, F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

    save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'result', 'icf', recall_partition)
    df_res.write.mode('overwrite').parquet(save_path)
    print(f"icf result saved: [{save_path}]")
    return save_path


