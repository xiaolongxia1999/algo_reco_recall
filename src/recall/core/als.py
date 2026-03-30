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


def als_implicit_params_from_cfg(als_cfg):
    """
    从 train.yaml 的 als 段读取 implicitPrefs / alpha。
    键不存在或值为 null 时返回 None，调用 get_user_item_embedding 时不传入 ALS（沿用 Spark 默认）。
    支持配置键 implicit_prefs（推荐）或 implicitPrefs。
    """
    implicit_prefs = None
    alpha = None
    if als_cfg is None:
        return implicit_prefs, alpha
    if 'implicit_prefs' in als_cfg and als_cfg.get('implicit_prefs') is not None:
        implicit_prefs = bool(als_cfg['implicit_prefs'])
    elif 'implicitPrefs' in als_cfg and als_cfg.get('implicitPrefs') is not None:
        implicit_prefs = bool(als_cfg['implicitPrefs'])
    if 'alpha' in als_cfg and als_cfg.get('alpha') is not None:
        alpha = float(als_cfg['alpha'])
    return implicit_prefs, alpha


def build_rating(df, weights={}, output_col='rating', groupby=[]):
    if not weights:
        raise Exception("has no weights specified")
    weight_cols = [F.col(col) * score for col, score in weights.items()]
    expr = functools.reduce(lambda x, y: x + y, weight_cols)
    df = df.withColumn(output_col, expr)
    if not groupby:
        raise Exception('have to specify group by cols!')
    # 去重,取最大分
    window = Window.partitionBy(groupby).orderBy(F.col(output_col).desc())
    df = df.withColumn('rn', F.row_number().over(window))
    df = df.where('rn = 1').drop('rn')
    return df


def convert_to_long(df, input_cols, suffix='_index'):
    output_cols = [c + suffix for c in input_cols]
    indexer = StringIndexer(inputCols=input_cols, outputCols=output_cols,handleInvalid="keep")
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


def get_user_item_embedding(
    df_ratings,
    user_col,
    item_col,
    rank=10,
    max_iter=1,
    reg_param=0.01,
    test_ratio=0.05,
    rating_col="rating",
    cold_start_strategy="drop",
    implicit_prefs=None,
    alpha=None,
    vector_namespace=None,
):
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

    # id转换成bigint
    index_df, m_indexer, output_cols = convert_to_long(df_ratings, input_cols=[user_col, item_col])

    dtrain, dtest = index_df.randomSplit([1 - test_ratio, test_ratio])

    user_col_cvt, item_col_cvt = output_cols[0], output_cols[1]
    als_kwargs = dict(
        rank=rank,
        maxIter=max_iter,
        regParam=reg_param,
        userCol=user_col_cvt,
        itemCol=item_col_cvt,
        ratingCol=rating_col,
        coldStartStrategy=cold_start_strategy,
    )
    # 仅当调用方显式传入时交给 ALS，否则使用 Spark ALS 构造器默认值（不传参）
    if implicit_prefs is not None:
        als_kwargs["implicitPrefs"] = bool(implicit_prefs)
    if alpha is not None:
        als_kwargs["alpha"] = float(alpha)
    als = ALS(**als_kwargs)
    model = als.fit(dtrain)

    def evaluate(model, trainset, testset):
        evaluator = RegressionEvaluator(metricName="rmse", labelCol=rating_col,
                                        predictionCol="prediction")
        train_preds = model.transform(trainset)
        test_preds = model.transform(testset)
        train_rmse = evaluator.evaluate(train_preds)
        test_rmse = evaluator.evaluate(test_preds)
        print(f"rmse: train {train_rmse}, test {test_rmse}")

    test_cnt = dtest.count()
    try:
        evaluate(model, dtrain, dtest)
    except:
        print(f'evaluate error! empty dataset, test_ratio: {test_ratio}, size: {test_cnt}')

    # todo: ALS物品推荐也可以作为一路，但id数量千万级还原id跑不动，ALS矩阵分解可以
    # rec_num = 10  # 推荐数量
    # rec_users = recommend_users(model, rec_num, m_indexer, user_col, user_col_cvt, item_col, item_col_cvt, rating_col)

    # 获取向量（vector_namespace 非空时写入独立子目录，避免同进程内多次训练互相覆盖）
    if vector_namespace:
        vec_root = os.path.join(PathConfig.DATA_DIR, 'middle', 'vectors', str(vector_namespace))
        u_savepath = os.path.join(vec_root, 'user_vec')
        i_savepath = os.path.join(vec_root, 'item_vec')
        model_path = os.path.join(PathConfig.MODEL_DIR, 'als', str(vector_namespace))
    else:
        u_savepath = os.path.join(PathConfig.DATA_DIR, 'middle', 'vectors', 'user_vec')
        i_savepath = os.path.join(PathConfig.DATA_DIR, 'middle', 'vectors', 'item_vec')
        model_path = os.path.join(PathConfig.MODEL_DIR, 'als')

    def get_vectors(model):
        user_vec = model.userFactors
        item_vec = model.itemFactors

        u_labels = m_indexer.labelsArray[0]
        u_idx_back = IndexToString(inputCol='id', outputCol=user_col, labels=u_labels)
        i_labels = m_indexer.labelsArray[1]
        i_idx_back = IndexToString(inputCol='id', outputCol=item_col, labels=i_labels)

        user_vec_back = u_idx_back.transform(user_vec).select(user_col, 'features')
        item_vec_back = i_idx_back.transform(item_vec).select(item_col, 'features')
        return user_vec_back, item_vec_back

    user_vec, item_vec = get_vectors(model)

    user_vec.write.option("compression", "none").mode('overwrite').parquet(u_savepath)
    item_vec.write.option("compression", "none").mode('overwrite').parquet(i_savepath)

    # user_vec.write.format('parquet').mode('overwrite').save(u_savepath)
    # item_vec.write.format('parquet').mode('overwrite').save(i_savepath)
    print(f"user embedding saved: [{u_savepath}]\n"
          f"item embedding saved: [{i_savepath}]")

    # todo: 把model.userFactors和model.itemFactors的id列转回string(用indexer)
    model.write().overwrite().option("compression", "none").save(model_path)
    print(f"model saved: [{model_path}]")
    print("save user and item vec finished!")

    return u_savepath, i_savepath


def test():
    # input_df = _read_data(cols)

    rank = 10   # 隐向量维度
    max_iter = 1
    reg_param = 0.01
    user_col = "user_id"
    item_col = "post_id"
    score_cols = ['is_click']
    rating_col = "rating"
    cold_start_strategy = "drop"
    weights = {'is_click': 1.0} # 评分矩阵的权重(各label加权), k:列名; value: 权重
    test_ratio = 0.05           # 不适合太大，这部分拿不到向量

    from recall.core.data_loader import _read_data_gen
    from spark_util import _init_spark
    spark = _init_spark()

    input_df = _read_data_gen(100, 30, 1e3, spark)

    get_user_item_embedding(input_df, user_col, item_col, weights, rank=10, max_iter=1, reg_param=0.01,
                             test_ratio=0.05, rating_col=rating_col, cold_start_strategy="drop")


if __name__ == '__main__':

    # train()

    test()