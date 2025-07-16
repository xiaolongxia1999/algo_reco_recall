# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/10 11:31
@Description: ALS矩阵分解
"""

import functools
import os.path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.feature import StringIndexer
from pyspark.ml.feature import IndexToString

from conf.system import PathConfig

spark = (SparkSession.builder
         .config("spark.executor.memory", "24g")
         .config("spark.driver.memory", "4g")
         .config("spark.executor.cores", "8")
         .config("spark.executor.instances", "2")
         .config("spark.sql.shuffle.partitions", "64")
         .config("spark.default.parallelism", "64")
         .config("spark.memory.fraction", "0.8")
         .config("spark.memory.storageFraction", "0.3")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.kryoserializer.buffer.max", "512m")
         .enableHiveSupport().getOrCreate())

def _read_data(cols=[]):
    path = '/Users/yalla/PycharmProjects/muslim_reco_recall/tmp/contrib/data/ummah曝光表.xlsx'
    pdf = pd.read_excel(path)
    headers = pdf.columns.tolist()
    sc = spark.sparkContext
    df = sc.parallelize(pdf.values.tolist()).toDF(headers)
    if cols:
        df = df.select(*cols)
    return df

def _read_data_random(user_num, item_num, rating_num):
    sc = spark.sparkContext
    import random
    user_ids = list(range(user_num))
    items_ids = list(range(item_num))

    ratings = [(random.choice(user_ids), random.choice(items_ids), 1) for i in range(int(rating_num))]
    ratings_df = sc.parallelize(ratings).toDF(['user_id', 'post_id', 'is_click'])
    for i in ['user_id', 'post_id']:
        ratings_df = ratings_df.withColumn(i, F.col(i).cast('string'))
    return ratings_df


def build_rating(df, weights={}, output_col='rating'):
    if weights:
        weight_cols = [F.col(col) * score for col, score in weights.items()]
        expr = functools.reduce(lambda x, y: x * y, weight_cols)
        df = df.withColumn(output_col, expr)
    return df


def convert_to_long(df, input_cols, suffix='_index'):
    output_cols = [c + suffix for c in input_cols]
    indexer = StringIndexer(inputCols=input_cols, outputCols=output_cols)
    model = indexer.fit(df)
    indexed = model.transform(df)
    return indexed, model, output_cols


def recommend_users(model, rec_num, m_indexer, user_col, user_col_cvt, item_col, item_col_cvt, rating_col):
    # todo: 确保userRecs包含了所有用户
    user_rec = model.recommendForAllUsers(rec_num)

    u_labels = m_indexer.labelsArray[0]
    u_idx_back = IndexToString(inputCol=user_col_cvt, outputCol=user_col, labels=u_labels)
    i_labels = m_indexer.labelsArray[1]
    i_idx_back = IndexToString(inputCol=item_col_cvt, outputCol=item_col, labels=i_labels)

    def _invert_id(df_rec):
        df_rec_expl = df_rec.withColumn('rec', F.explode('recommendations')) \
                      .withColumn(item_col_cvt, F.col(f'rec.{item_col_cvt}')) \
                      .withColumn(rating_col, F.col(f'rec.{rating_col}')) \
                      .drop('recommendations', 'rec')

        df_rec_back = u_idx_back.transform(df_rec_expl)
        df_rec_back = i_idx_back.transform(df_rec_back).select(user_col, item_col, rating_col)

        window_spec = Window.partitionBy(user_col).orderBy(F.desc(rating_col))
        df_ranked = df_rec_back.withColumn("rank", F.row_number().over(window_spec))

        # 按 A 分组，收集 B（已按 C 排序）
        # todo: 会转回来NaN, 工程取时可能报错
        df_rec_last = df_ranked.groupBy(user_col).agg(
            F.concat_ws(',', F.collect_list(item_col)).alias(item_col),
            F.concat_ws(',', F.collect_list(rating_col)).alias(rating_col)
        )
        return df_rec_last

    u2i = _invert_id(user_rec)
    return u2i

def get_user_item_embedding(input_df, user_col, item_col, weights, rank=10, max_iter=1, reg_param=0.01,
                         test_ratio=0.05, rating_col="rating", cold_start_strategy="drop"):

    # rank = 10   # 隐向量维度
    # max_iter = 1
    # reg_param = 0.01
    # user_col = "user_id"
    # item_col = "post_id"
    # score_cols = ['is_click']
    # rating_col = "rating"
    # cold_start_strategy = "drop"
    # weights = {'is_click': 1.0} # 评分矩阵的权重(各label加权), k:列名; value: 权重
    # test_ratio = 0.05           # 不适合太大，这部分拿不到向量

    ratings = build_rating(input_df, weights, output_col=rating_col)

    # id转换成bigint
    index_df, m_indexer, output_cols = convert_to_long(ratings, input_cols=[user_col, item_col])

    dtrain, dtest = index_df.randomSplit([1 - test_ratio, test_ratio])

    user_col_cvt, item_col_cvt = output_cols[0], output_cols[1]
    als = ALS(rank=rank, maxIter=max_iter, regParam=reg_param, userCol=user_col_cvt, itemCol=item_col_cvt,
              ratingCol=rating_col, coldStartStrategy=cold_start_strategy)
    model = als.fit(dtrain)

    def evaluate(model, trainset, testset):
        evaluator = RegressionEvaluator(metricName="rmse", labelCol=rating_col,
                                        predictionCol="prediction")
        train_preds = model.transform(trainset)
        test_preds = model.transform(testset)
        train_rmse = evaluator.evaluate(train_preds)
        test_rmse = evaluator.evaluate(test_preds)
        print(f"rmse: train {train_rmse}, test {test_rmse}")

    evaluate(model, dtrain, dtest)

    # todo: ALS物品推荐也可以作为一路，但id数量千万级还原id跑不动，ALS矩阵分解可以
    # rec_num = 10  # 推荐数量
    # rec_users = recommend_users(model, rec_num, m_indexer, user_col, user_col_cvt, item_col, item_col_cvt, rating_col)

    # 获取向量
    u_savepath = os.path.join(PathConfig.DATA_DIR, 'user_vec')
    i_savepath = os.path.join(PathConfig.DATA_DIR, 'item_vec')
    model_path = os.path.join(PathConfig.MODEL_DIR, 'als')
    model.userFactors.write.format('parquet').mode('overwrite').save(u_savepath)
    model.itemFactors.write.format('parquet').mode('overwrite').save(i_savepath)
    model.save(model_path)
    print(f"model saved: [{model_path}]\n"
          f"user embedding saved: [{u_savepath}]"
          f"item embedding saved: [{i_savepath}]")
    print("save user and item vec finished!")

    return u_savepath, i_savepath

def test():
    # input_df = _read_data(cols)

    input_df = _read_data_random(100, 30, 1e3)




if __name__ == '__main__':

    train()
