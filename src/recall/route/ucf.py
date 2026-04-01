# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 09:47
@Description: UCF(User-based Collabration Filter)
"""

import os
import json
from collections import defaultdict

import pandas as pd
from pyspark.sql import functions as F

from conf.system import PathConfig
from utils.common_util import compress_to_gzip_base64


def ucf(df_behavior, dt, id_col, behave_col, rating_col, time_col, item_id_col, output_col, limit, ann_search_path, recall_partition='ucf',
        similar_id_col='similar_ids', similar_score_col='similar_scores', internal_truncate=True):
    # dt = '2025-07-01'
    # id_col = 'user_id'
    # behave_col = 'item_list'
    # rating_col = 'ratings'
    # time_col = 'exposure_timestamp'    # 曝光时间
    # similar_score_col = 'similarity_score'
    # output_col = 'post_list'     # 召回结果, json格式，例如: {'item1': score1, 'item2': score2, ..., 'itemN': scoreN}
    # limit = 100                    # internal_truncate=True 时 pandas 内最多保留条数；False 时不截断（供后续按 label 剔除再截断）
    #
    # recall_partition = 'ucf'        # 召回路名


    spark = df_behavior.sparkSession
    df_similar = spark.read.parquet(ann_search_path)
    df_joined = df_similar.join(df_behavior, on=df_similar[similar_id_col]==df_behavior[id_col], how='left').drop(df_behavior[id_col])

    def calc_score(pdf):
        id_val = str(pdf.iloc[0][id_col])
        dic_score = defaultdict(lambda :[0.0, 0.0])
        for idx, row in pdf.iterrows():
            similarity = row[similar_score_col]
            dic = {}
            if row[behave_col] is not None and row[rating_col] is not None:
                dic = dict(zip(row[behave_col], row[rating_col]))

            for k,v in dic.items():
                dic_score[k][0] += similarity * v
                dic_score[k][1] += similarity

        recall_score = {}
        for item_id in dic_score:
            fz, fm = dic_score[item_id][0], dic_score[item_id][1]
            # 防止分母为 0：相似度权重为 0 时 fz 也通常为 0（0/0 -> NaN）
            if fm == 0:
                recall_score[item_id] = 0.0
            else:
                recall_score[item_id] = float(fz / fm)
            # 仍兜底：理论上不会再 NaN
            if str(recall_score[item_id]).lower() == 'nan':
                recall_score[item_id] = 0.0

        ordered = sorted(recall_score.items(), key=lambda x: x[1], reverse=True)
        if internal_truncate:
            ordered = ordered[: int(limit)]
        trunc_map = [(k, round(v, 2)) for k, v in ordered]  # 保留2位小数,防止占存储过大
        json_str = json.dumps(dict(trunc_map))
        compressed = compress_to_gzip_base64(json_str)
        pdf_res = pd.DataFrame([{id_col: id_val, output_col: compressed}])
        return pdf_res


    schema = f"{id_col} string,{output_col} string"
    df_res = df_joined.groupby(id_col).applyInPandas(calc_score, schema)
    df_res = df_res.withColumn(id_col, F.col(id_col).cast('string'))

    # 召回路、创建、修改时间
    df_res = df_res.withColumn('recall_partition', F.lit(recall_partition))
    df_res = df_res.withColumn('dt', F.lit(dt))
    for c in ['create_time', 'update_time']:
        df_res = df_res.withColumn(c, F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

    save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'ucf', recall_partition)
    df_res.write.mode('overwrite').parquet(save_path)
    print(f"ucf result saved: [{save_path}]")
    return save_path
