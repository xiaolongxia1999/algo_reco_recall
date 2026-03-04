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
        similar_id_col='similar_ids', similar_score_col='similar_scores', biz_name=None):
    """
    ucf获取召回列表
    Args:
        df_behavior(pyspark.sql.DataFrame): 历史行为表，三列. user、item序列、item行为权重聚合rating，item序列为去重，同一item可能多个(不同session_id)
        dt: 日期
        id_col: 用户列
        behave_col: 行为序列
        rating_col: 行为分聚合的序列。长度和behave_col相同
        time_col: 时间列，此处无用
        item_id_col: 物品列，此处无用
        output_col: 输出列。ucf计算出的item召回列表
        limit: 召回列表截断数
        ann_search_path: user相似用户DataFrame的读取路径，包含：userid、相似userid、相似分。没有按user聚合成列表
        recall_partition:
        similar_id_col:
        similar_score_col:

    Returns:

    """
    # dt = '2025-07-01'
    # id_col = 'userid'
    # behave_col = 'item_list'
    # rating_col = 'ratings'
    # time_col = 'exposure_timestamp'    # 曝光时间
    # similar_score_col = 'similarity_score'
    # output_col = 'post_list'     # 召回结果, json格式，例如: {'item1': score1, 'item2': score2, ..., 'itemN': scoreN}
    # limit = 100                    # 最多召回数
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
                dic = defaultdict(lambda :0.0)
                # 评分聚合
                for _id, rating in zip(row[behave_col], row[rating_col]):
                    dic[_id] += rating

            for k,v in dic.items():
                dic_score[k][0] += similarity * v
                dic_score[k][1] += similarity

        recall_score = {}
        for item_id in dic_score:
            recall_score[item_id] = float(dic_score[item_id][0] / dic_score[item_id][1])
            if str(recall_score[item_id]).lower() == 'nan':
                raise ValueError(f'err: {id_val}, fz: {dic_score[item_id][0]}, fm: {dic_score[item_id][1]}')

        trunc_map = sorted(recall_score.items(), key=lambda x:x[1], reverse=True)[:limit]
        trunc_map = [(int(k), round(v, 2)) for k, v in trunc_map]  # 保留2位小数,防止占存储过大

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

    save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'result', 'ucf', recall_partition)
    df_res.write.mode('overwrite').parquet(save_path)
    print(f"ucf result saved: [{save_path}]")
    return save_path
