# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 09:47
@Description: ICF(Item-based Collabration Filter)
"""

import os
import json
import math
from collections import defaultdict

import pandas as pd
from pyspark.sql import functions as F

from conf.system import PathConfig
from utils.common_util import compress_to_gzip_base64

from recall.route.ucf import _anchor_behavior_id_set, _gzip_json_from_ordered_items


def icf(
    df_behavior,
    dt,
    id_col,
    behave_col,
    rating_col,
    time_col,
    item_id_col,
    output_col,
    limit,
    ann_search_path,
    recall_partition='icf',
    recent_n=20,
    similar_id_col='similar_ids',
    similar_score_col='similar_scores',
    internal_truncate=True,
    raw_recall_col=None,
    exclude_behavior_history_from_output=False,
    write_partitions=None,
    ann_config_top_n=None,
):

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
    # limit = 100  # internal_truncate=True 时 pandas 内最多保留条数；False 时不截断
    # recent_n = 20  # 最近的N条行为
    # output_col = 'post_list'  # 召回结果, json格式，例如: {'item1': score1, 'item2': score2, ..., 'itemN': scoreN}
    #
    # ann_config_top_n: 与 ann_search.top_n 一致。若与 recent_n 同时给入，当某用户 recent
    # 截断后条数 n_anchor 小于 recent_n 时，对该用户每条边仅取前 k 个 item–item 邻居
    # k=ceil(ann_config_top_n*recent_n/n_anchor)（上取整）；否则 k=ann_config_top_n。需与上游
    # FAISS 的 K 上界（通常按全量最稀用户放大的 top_n）配合；None 时保持原逻辑（整表邻居全用）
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
        # todo: 最近浏览的的topN物品阶截断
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
    df_behavior_explode = df_behavior_zip.select(
        id_col, F.explode('dic').alias(item_id_col, rating_col)
    )

    df_joined = (df_behavior_explode.join(df_similar, on=item_id_col, how='left')
                 .drop(df_similar[item_id_col]))

    _strip_hist = bool(exclude_behavior_history_from_output)
    _raw_name = (str(raw_recall_col).strip() if raw_recall_col else '') or ('recalled' if _strip_hist else '')

    if _strip_hist:
        # 去重输出时排除「完整」行为历史；ICF 打分仍仅用 recent_n 截断后的 df_behavior_latest
        df_anchor = df_behavior.select(
            F.col(id_col),
            F.col(behave_col).alias('anchor_item_list'),
        )
        df_joined = df_joined.join(df_anchor, on=id_col, how='left')

    t0 = int(ann_config_top_n) if ann_config_top_n is not None and int(ann_config_top_n) > 0 else 0
    r0 = int(recent_n) if int(recent_n) > 0 else 0

    def _slice_similar_lists(sim_list, sc_list, k_per_list):
        if k_per_list is None:
            if sim_list is None or sc_list is None:
                return [], []
            sim_list = list(sim_list) if not isinstance(sim_list, list) else sim_list
            sc_list = list(sc_list) if not isinstance(sc_list, list) else sc_list
            return sim_list, sc_list
        if sim_list is None or sc_list is None:
            return [], []
        sim_list = list(sim_list) if not isinstance(sim_list, list) else sim_list
        sc_list = list(sc_list) if not isinstance(sc_list, list) else sc_list
        k = min(int(k_per_list), len(sim_list), len(sc_list))
        if k <= 0:
            return [], []
        return sim_list[:k], sc_list[:k]

    def calc_score(pdf):
        id_val = str(pdf.iloc[0][id_col])
        n_anchor = int(len(pdf))
        if t0 > 0 and r0 > 0 and n_anchor < r0:
            k_per_list = int(math.ceil(float(t0 * r0) / float(max(1, n_anchor))))
        elif t0 > 0:
            k_per_list = t0
        else:
            k_per_list = None
        dic_score = defaultdict(lambda: [0.0, 0.0])
        for idx, row in pdf.iterrows():
            rating = row[rating_col]
            similar_items = row[similar_id_col]
            similar_scores = row[similar_score_col]

            if similar_items is None or similar_scores is None:
                similar_items = []
                similar_scores = []
            similar_items, similar_scores = _slice_similar_lists(similar_items, similar_scores, k_per_list)
            dic = dict(zip(similar_items, similar_scores))
            for k, v in dic.items():
                dic_score[k][0] += rating * v
                dic_score[k][1] += v

        recall_score = {}
        for item_id in dic_score:
            recall_score[item_id] = float(dic_score[item_id][0] / dic_score[item_id][1])

        ordered = sorted(recall_score.items(), key=lambda x: x[1], reverse=True)

        if _strip_hist:
            al = None
            if 'anchor_item_list' in pdf.columns:
                al = pdf.iloc[0]['anchor_item_list']
            hist = _anchor_behavior_id_set(al)
            raw_compressed = _gzip_json_from_ordered_items(ordered)
            filtered = [(k, v) for k, v in ordered if str(k) not in hist]
            out_ordered = filtered[: int(limit)]
            out_compressed = _gzip_json_from_ordered_items(out_ordered)
            row = {id_col: id_val, output_col: out_compressed, _raw_name: raw_compressed}
            return pd.DataFrame([row])

        if internal_truncate:
            ordered = ordered[: int(limit)]
        trunc_map = [(k, round(v, 2)) for k, v in ordered]  # 保留2位小数,防止占存储过大
        json_str = json.dumps(dict(trunc_map))
        compressed = compress_to_gzip_base64(json_str)
        row = {id_col: id_val, output_col: compressed}
        if _raw_name:
            row[_raw_name] = compressed
        pdf_res = pd.DataFrame([row])
        return pdf_res

    schema = f"{id_col} string,{output_col} string" + (f",{_raw_name} string" if _raw_name else '')
    df_res = df_joined.groupby(id_col).applyInPandas(calc_score, schema)

    # 召回路、创建、修改时间
    df_res = df_res.withColumn('recall_partition', F.lit(recall_partition))
    df_res = df_res.withColumn('dt', F.lit(dt))
    for c in ['create_time', 'update_time']:
        df_res = df_res.withColumn(c, F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

    save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'icf', recall_partition)
    if write_partitions is not None and int(write_partitions) > 0:
        df_res = df_res.repartition(int(write_partitions))
    df_res.write.mode('overwrite').parquet(save_path)
    print(f"icf result saved: [{save_path}]")
    return save_path


