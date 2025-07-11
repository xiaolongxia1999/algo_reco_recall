import functools

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.feature import StringIndexer
from pyspark.ml.feature import IndexToString

spark = SparkSession.builder.master('local[4]').enableHiveSupport().getOrCreate()

def _read_data(cols=[]):
    path = '/Users/yalla/PycharmProjects/muslim_reco_recall/tmp/contrib/data/ummah曝光表.xlsx'
    pdf = pd.read_excel(path)
    headers = pdf.columns.tolist()
    sc = spark.sparkContext
    df = sc.parallelize(pdf.values.tolist()).toDF(headers)
    if cols:
        df = df.select(*cols)
    return df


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


def convert_id_to_raw(m_indexer, user_rec, item_rec, user_col, user_col_cvt, item_col, item_col_cvt, ratingCol):
    # todo: 确保userRecs包含了所有用户
    u_labels = m_indexer.labelsArray[0]
    u_idx_back = IndexToString(inputCol=user_col_cvt, outputCol=user_col, labels=u_labels)
    i_labels = m_indexer.labelsArray[1]
    i_idx_back = IndexToString(inputCol=item_col_cvt, outputCol=item_col, labels=i_labels)

    def _invert_id(df_rec):
        df_rec_expl = df_rec.withColumn('rec', F.explode('recommendations')) \
                      .withColumn(item_col_cvt, F.col(f'rec.{item_col_cvt}')) \
                      .withColumn(ratingCol, F.col(f'rec.{ratingCol}')) \
                      .drop('recommendations', 'rec')

        df_rec_back = u_idx_back.transform(df_rec_expl)
        df_rec_back = i_idx_back.transform(df_rec_back).select(user_col, item_col, ratingCol)

        window_spec = Window.partitionBy(user_col).orderBy(F.desc(ratingCol))
        df_ranked = df_rec_back.withColumn("rank", F.row_number().over(window_spec))

        # 按 A 分组，收集 B（已按 C 排序）
        # todo: 会转回来NaN, 工程取时可能报错
        df_rec_last = df_ranked.groupBy(user_col).agg(
            F.concat_ws(',', F.collect_list(item_col)).alias(item_col),
            F.concat_ws(',', F.collect_list(ratingCol)).alias(ratingCol)
        )
        return df_rec_last

    u2u = _invert_id(user_rec)
    i2i = _invert_id(item_rec)
    return u2u, i2i

def train():
    rank = 10
    maxIter = 5
    regParam = 0.01
    user_col = "user_id"
    item_col = "post_id"
    score_cols = ['is_click']
    ratingCol = "rating"
    coldStartStrategy = "drop"
    weights = {'is_click': 1.0} # 评分矩阵的权重(各label加权), k:列名; value: 权重
    test_ratio = 0.2

    rec_num = 10    # 推荐数量

    cols = [user_col, item_col] + score_cols

    input_df = _read_data(cols)

    ratings = build_rating(input_df, weights, output_col=ratingCol)

    # id转换成bigint
    index_df, m_indexer, output_cols = convert_to_long(ratings, input_cols=[user_col, item_col])

    training, test = index_df.randomSplit([1 - test_ratio, test_ratio])

    user_col_cvt, item_col_cvt = output_cols[0], output_cols[1]
    als = ALS(rank=rank, maxIter=maxIter, regParam=regParam, userCol=user_col_cvt, itemCol=item_col_cvt,
              ratingCol=ratingCol, coldStartStrategy=coldStartStrategy)
    model = als.fit(training)

    # 评估
    predictions = model.transform(test)
    evaluator = RegressionEvaluator(metricName="rmse", labelCol=ratingCol,
                                    predictionCol="prediction")
    rmse = evaluator.evaluate(predictions)
    print("Root-mean-square error = " + str(rmse))

    # Generate top 10 movie recommendations for each user
    u_rec = model.recommendForAllUsers(rec_num)
    # Generate top 10 user recommendations for each movie
    i_rec = model.recommendForAllItems(rec_num)

        # u_rec = u_rec.withColumn('rec_k', F.map_keys('recommendations')).withColumn('rec_v', F.map_values())
        # u_rec_expl.withColumn("keys", F.)

        # user_recs_back.foreachPartition(
        # )
    u2u, i2i = convert_id_to_raw(m_indexer, u_rec, i_rec, user_col, user_col_cvt, item_col, item_col_cvt, ratingCol)
    return u2u, i2i

    # # Generate top 10 movie recommendations for a specified set of users
    # users = ratings.select(als.getUserCol()).distinct().limit(3)
    # userSubsetRecs = model.recommendForUserSubset(users, 10)
    # # Generate top 10 user recommendations for a specified set of movies
    # movies = ratings.select(als.getItemCol()).distinct().limit(3)
    # movieSubSetRecs = model.recommendForItemSubset(movies, 10)



if __name__ == '__main__':

    train()
