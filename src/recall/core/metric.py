# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 18:01
@Description: 召回评估指标
"""

import numpy as np
from pyspark.sql.functions import udf
from pyspark.sql.types import DoubleType
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, size, array_intersect, avg
from pyspark.sql import functions as F


def NDCG(true_items, pred_items, k=None):
    # 简化的NDCG计算（实际需根据业务调整）
    if not k:
        k = len(true_items)
    rel = [1 if item in true_items else 0 for item in pred_items[:k]]
    dcg = sum([rel[i] / np.log2(i + 2) for i in range(len(rel))])
    idcg = sum([1 / np.log2(i + 2) for i in range(min(len(true_items), k))])
    return float(dcg / idcg) if idcg > 0 else 0.0


def MAP(true_items, pred_items):
    hits = 0
    precision_sum = 0
    for i, item in enumerate(pred_items):
        if item in true_items:
            hits += 1
            precision_sum += hits / (i + 1)
    return float(precision_sum / len(true_items)) if len(true_items) > 0 else 0.0


def summary(df, truth_col, prediction_col, ndcg_k=None, top_ks=[10, 50, 100]):
    # 填充空列表
    @F.udf(returnType='array<string>')
    def fill(c):
        return c if c is not None else []
    for c in [truth_col, prediction_col]:
        df = df.withColumn(c, fill(F.col(c)))

    # 计算指标: hit, recall, precision
    df = df.withColumn("hits", F.expr(f"size(array_intersect({truth_col}, {prediction_col}))")) \
           .withColumn("recall", F.col("hits") / F.size(truth_col)) \
           .withColumn("precision", F.col("hits") / F.size(prediction_col)) \
           .withColumn("hit_rate", (F.col("hits") > 0).cast("int"))

    # ndcg
    ndcg_udf = udf(NDCG, DoubleType())
    if ndcg_k:
        df = df.withColumn("ndcg", ndcg_udf(truth_col, prediction_col, F.lit(ndcg_k)))
    else:
        df = df.withColumn("ndcg", ndcg_udf(truth_col, prediction_col))
    # map
    map_udf = udf(MAP, DoubleType())
    df = df.withColumn("map", map_udf(truth_col, prediction_col))

    @F.udf(returnType='array<string>')
    def array_trunc(c, n):
        return c[:n]

    # 计算hit@k、recall@k
    names = []
    for k in top_ks:
        kname = '0'*(3 - len(str(k))) + str(k)
        recall_col = f'recall_{k}_items'
        hit_recall_k = f'hits_recall_{k}'
        recall_k = f'recall_{kname}'
        hit_rate_k = f'hit_rate_{kname}'
        df = df.withColumn(recall_col, array_trunc(F.col(prediction_col), F.lit(k)))\
            .withColumn(hit_recall_k, F.expr(f"size(array_intersect( {recall_col}, {truth_col}))")) \
            .withColumn(recall_k, F.col(hit_recall_k) / F.size(truth_col)) \
            .withColumn(hit_rate_k, (F.col(hit_recall_k) > 0).cast("int"))
            #.drop(recall_col, hit_recall_k, recall_k)
        names.extend((recall_k, hit_rate_k))

    exprs = []
    for i in names:
        expr = F.avg(i).alias(i)
        exprs.append(expr)

    metrics = df.agg(
        F.avg("recall").alias("recall"),
        F.avg("precision").alias("precision"),
        F.avg("hit_rate").alias("hit_rate"),
        F.avg("ndcg").alias("ndcg"),
        F.avg("map").alias("map"),
        *exprs
    )

    _summary = metrics.toPandas().transpose().rename(columns={0:'metric(%)'})
    _summary['metric(%)'] = _summary['metric(%)'].apply(lambda x: x*100).apply(lambda x: f'{x:.2f}')
    _summary.sort_index(ascending=True, inplace=True)
    return _summary


def main():
    # 示例数据
    data = [
        (1, ["item1", "item2", "item3"], ["item2", "item4", "item5"]),
        (2, ["item4", "item5"], ["item1", "item5", "item6"]),
        (3, ["item1", "item3"], ["item7", "item8"])
    ]
    from spark_util import _init_spark
    spark = _init_spark()
    df = spark.createDataFrame(data, ["user_id", 'truth', 'pred'])

    summary(df, 'truth', 'pred')

if __name__ == '__main__':

    main()
