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


def _gzip_json_from_ordered_items(ordered_items):
    """ordered_items: [(item_id, score), ...] 按分数降序；写入 gzip+base64 json dict（键转 str）。"""
    d = {str(k): round(float(v), 2) for k, v in ordered_items}
    return compress_to_gzip_base64(json.dumps(d, ensure_ascii=False))


def _anchor_behavior_id_set(al):
    """
    将 anchor 行为 item 列转为 str 集合；兼容 list / tuple / numpy.ndarray / None。
    applyInPandas 里 ``anchor_item_list`` 常为 ndarray，**不可**写 ``(al or [])``（会触发真值歧义）。
    """
    if al is None:
        return set()
    try:
        seq = al.tolist() if hasattr(al, 'tolist') else list(al)
    except Exception:
        return set()
    out = set()
    for x in seq:
        if x is None:
            continue
        try:
            out.add(str(x))
        except Exception:
            continue
    return out


def ucf(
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
    recall_partition='ucf',
    similar_id_col='similar_ids',
    similar_score_col='similar_scores',
    internal_truncate=True,
    raw_recall_col=None,
    exclude_behavior_history_from_output=False,
    write_partitions=None,
):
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
    # exclude_behavior_history_from_output=True：raw_recall_col 存完整排序结果；output_col 为去掉 anchor
    # 行为物品（anchor_item_list）后按原相对顺序再截断 limit（此时忽略 internal_truncate 对 output 的截断语义）

    spark = df_behavior.sparkSession
    df_similar = spark.read.parquet(ann_search_path)
    df_joined = df_similar.join(df_behavior, on=df_similar[similar_id_col]==df_behavior[id_col], how='left').drop(df_behavior[id_col])

    _strip_hist = bool(exclude_behavior_history_from_output)
    _raw_name = (str(raw_recall_col).strip() if raw_recall_col else '') or ('recalled' if _strip_hist else '')

    if _strip_hist:
        df_anchor = df_behavior.select(
            F.col(id_col),
            F.col(behave_col).alias('anchor_item_list'),
        )
        df_joined = df_joined.join(df_anchor, on=id_col, how='left')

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
    df_res = df_res.withColumn(id_col, F.col(id_col).cast('string'))

    # 召回路、创建、修改时间
    df_res = df_res.withColumn('recall_partition', F.lit(recall_partition))
    df_res = df_res.withColumn('dt', F.lit(dt))
    for c in ['create_time', 'update_time']:
        df_res = df_res.withColumn(c, F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

    save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'ucf', recall_partition)
    if write_partitions is not None and int(write_partitions) > 0:
        df_res = df_res.repartition(int(write_partitions))
    df_res.write.mode('overwrite').parquet(save_path)
    print(f"ucf result saved: [{save_path}]")
    return save_path
