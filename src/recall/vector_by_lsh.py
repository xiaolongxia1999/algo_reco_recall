# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 13:33
@Description: 
"""

from pyspark.sql import SparkSession
from pyspark.ml.feature import IndexToString, StringIndexer
from pyspark.ml.linalg import SparseVector, Vectors
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import numpy as np

# 初始化Spark会话
spark = SparkSession.builder \
    .appName("LargeScaleCF") \
    .master('local[*]') \
    .config("spark.executor.memory", "16g") \
    .config("spark.driver.memory", "8g") \
    .config("spark.executor.cores", "4") \
    .config("spark.executor.instances", "8") \
    .getOrCreate()

# 模拟生成千万级用户行为数据（实际应替换为真实数据源）
num_users = 100
num_items = 30
sparsity = 1  # 万分之一的稀疏度

# 创建稀疏评分数据（user_id, item_id, rating）
data = []
for _ in range(int(num_users * num_items * sparsity)):
    user = np.random.randint(1, num_users + 1)
    item = np.random.randint(1, num_items + 1)
    rating = np.random.randint(1, 6)
    data.append((f"user_{user}", f"item_{item}", rating))

# 创建DataFrame并建立索引（减少存储开销）
df = spark.createDataFrame(data, ["user_str", "item_str", "rating"])

# 将用户和物品转换为数值ID（节省内存）
user_indexer = StringIndexer(inputCol="user_str", outputCol="user_id").fit(df)
item_indexer = StringIndexer(inputCol="item_str", outputCol="item_id").fit(df)
df = user_indexer.transform(df)
df = item_indexer.transform(df)

# 缓存处理后的数据
df = df.select("user_id", "item_id", "rating").persist()


def ucf_recall(spark_df, target_user_id, top_n_users=50, top_n_items=100):
    """ 基于用户的协同过滤召回 """
    # 转换为稀疏矩阵表示（用户特征向量）
    user_vectors = spark_df.groupBy("user_id").agg(
        F.collect_list("item_id").alias("item_ids"),
        F.collect_list("rating").alias("ratings")
    ).rdd.map(lambda row: (
        row["user_id"],
        Vectors.sparse(num_items,
                       sorted(zip(row["item_ids"], row["ratings"])),
                       )
    )).toDF(["user_id", "user_vector"])

    # 计算用户相似度矩阵（使用余弦相似度）
    from pyspark.ml.feature import BucketedRandomProjectionLSH
    brp = BucketedRandomProjectionLSH(
        inputCol="user_vector",
        outputCol="hashes",
        bucketLength=0.1,
        numHashTables=5
    )
    model = brp.fit(user_vectors)
    similar_users = model.approxSimilarityJoin(
        user_vectors, user_vectors, 0.5, "cosineDistance"
    )

    # 找到目标用户的相似用户
    target_similar_users = similar_users.filter(
        (F.col("datasetA.user_id") == target_user_id) &
        (F.col("datasetB.user_id") != target_user_id)
    ).orderBy("cosineDistance").limit(top_n_users)

    # 获取相似用户喜欢的物品（排除目标用户已交互的）
    target_items = spark_df.filter(F.col("user_id") == target_user_id).select("item_id").collect()
    target_items = [x["item_id"] for x in target_items]

    recall_items = target_similar_users.join(
        spark_df,
        F.col("datasetB.user_id") == F.col("user_id")
    ).filter(~F.col("item_id").isin(target_items)) \
        .groupBy("item_id").agg(F.count("*").alias("score")) \
        .orderBy(F.desc("score")).limit(top_n_items)

    return recall_items.select("item_id").rdd.flatMap(lambda x: x).collect()


def icf_recall(spark_df, target_user_id, top_n_items=100):
    """ 基于物品的协同过滤召回 """
    # 转换为物品特征向量
    item_vectors = spark_df.groupBy("item_id").agg(
        F.collect_list("user_id").alias("user_ids"),
        F.collect_list("rating").alias("ratings")
    ).rdd.map(lambda row: (
        row["item_id"],
        Vectors.sparse(num_users,
                       sorted(zip(row["user_ids"], row["ratings"])),
                       )
    )).toDF(["item_id", "item_vector"]).persist()

    # 获取目标用户的历史物品
    target_items = spark_df.filter(F.col("user_id") == target_user_id).select("item_id").collect()
    target_items = [x["item_id"] for x in target_items]

    if not target_items:
        return []

    # 使用LSH加速相似物品查找
    from pyspark.ml.feature import BucketedRandomProjectionLSH
    brp = BucketedRandomProjectionLSH(
        inputCol="item_vector",
        outputCol="hashes",
        bucketLength=0.1,
        numHashTables=5
    )
    model = brp.fit(item_vectors)

    # 批量查询相似物品（避免多次join）
    similar_items = model.approxSimilarityJoin(
        item_vectors.filter(F.col("item_id").isin(target_items)),
        item_vectors,
        0.5,
        "cosineDistance"
    ).filter(~F.col("datasetB.item_id").isin(target_items)) \
        .groupBy("datasetB.item_id").agg(F.min("cosineDistance").alias("score")) \
        .orderBy("score").limit(top_n_items)

    return similar_items.select("item_id").rdd.flatMap(lambda x: x).collect()







### 混合召回
def hybrid_recall(spark_df, target_user_id, ucf_top_n=100, icf_top_n=100):
    """ 混合召回策略 """
    # 并行执行两路召回
    from threading import Thread
    ucf_result = []
    icf_result = []

    def run_ucf():
        nonlocal ucf_result
        ucf_result = ucf_recall(spark_df, target_user_id, top_n_items=ucf_top_n)

    def run_icf():
        nonlocal icf_result
        icf_result = icf_recall(spark_df, target_user_id, top_n_items=icf_top_n)

    t1 = Thread(target=run_ucf)
    t2 = Thread(target=run_icf)
    t1.start();
    t2.start()
    t1.join();
    t2.join()

    # 合并结果并去重
    return list(set(ucf_result + icf_result))


# 使用示例
target_user = 123456  # 示例目标用户
recall_items = hybrid_recall(df, target_user)
print(f"为用户{target_user}召回{len(recall_items)}个物品")