# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 19:46
@Description: 
"""

from pyspark.ml.feature import BucketedRandomProjectionLSH
from pyspark.ml.feature import Normalizer


def lsh(user_embedding_df, vec_col, output_col,params={}, l2_normlize=True):
    # 对用户向量建立LSH索引

    norm_col = vec_col + '_norm'
    if l2_normlize:
        normalizer = Normalizer(inputCol=vec_col, outputCol=norm_col, p=2.0)
        user_embedding_df = normalizer.transform(user_embedding_df)
    brp = BucketedRandomProjectionLSH(
        inputCol=norm_col,
        outputCol="hashes",
        bucketLength=0.1,
        numHashTables=3)

    user_lsh_model = brp.fit(user_embedding_df)
    similar_users = user_lsh_model.approxSimilarityJoin(
        user_embedding_df, user_embedding_df, 0.5, output_col)
    return similar_users
