# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 19:53
@Description: 
"""
import os.path as osp

import numpy as np
from pyspark.sql import functions as F

from spark_util import _init_spark
from recall.core.als import get_user_item_embedding, build_rating
from recall.core.ann_search import distribute_ann_search_faiss
from recall.route.ucf import ucf
from recall.route.icf import icf
from conf.system import PathConfig
from recall.core import data_loader

def build_data(spark, row_num, vec_dim, cols):
    id_col, vec_col = tuple(cols)
    arr = np.random.random(row_num * vec_dim).reshape((row_num, vec_dim)).tolist()

    ids = np.random.randint(0, row_num, row_num).astype(str).tolist()
    arr1 = list(zip(ids, arr))
    df = spark.sparkContext.parallelize(arr1).toDF(cols)
    df = df.withColumn(id_col, F.col(id_col).cast('string'))
    print("schema")
    df.printSchema()
    return df


def merge_recall_routes(result_paths, cols, spark):
    """
    各路召回union，注意不是真正的融合（如去重、蛇形融合）
    :param df_recall_list:
    :param cols:
    :return:
    """
    df_recall_list = []
    for path in result_paths:
        df = spark.read.parquet(path).select(cols)
        df_recall_list.append(df)
    if len(df_recall_list) == 0:
        raise ValueError(f'empty result, currently {len(df_recall_list)} recall routes')
    df_recall = df_recall_list[0]
    for df in df_recall_list[1:]:
        df_recall = df_recall.union(df)
    return df_recall


def _save(df, cols, table, mode='overwrite'):
    df.select(cols).write.mode(mode).saveAsTable(table)
    print(f"save to table `{table}` succeed!")


def _read_parquet_data(path, spark):
    return spark.read.parquet(path)

def _read_config(iteration):
    from utils import common_util
    cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    config = common_util.read_yml_as_dict(cf_path)
    return config

def get_user_history(df, id_col, item_col, rating_col, time_col):
    # todo: 填充时注意，agg_cols都是填充完的，否则collect_list会打乱顺序
    df = df.fillna('-', subset=[time_col])

    agg_exprs = []
    agg_cols = [item_col, rating_col, time_col]
    for col in agg_cols:
        expr = F.collect_list(F.col(col)).alias(col)
        agg_exprs.append(expr)
    df_user_hist = df.groupby(id_col).agg(*agg_exprs)
    df_user_hist = df_user_hist.withColumnRenamed(item_col, 'item_list')
    return df_user_hist


def run():
    output_cols = ['dt', 'user_id', 'post_list', 'recall_partition', 'create_time', 'update_time']
    table = None
    iteration = 'recall_als_2507'
    dt = '2025-07-01'

    spark = _init_spark()

    cfg = _read_config(iteration)

    data_cfg = cfg.data
    user_col = data_cfg.input_cols.user_col
    item_col = data_cfg.input_cols.item_col
    ts_col = data_cfg.input_cols.click_ts_col

    filter_expr = data_cfg.interest_expr

    als_cfg = cfg.als
    rank = int(als_cfg.rank)
    max_iter = int(als_cfg.max_iter)
    weights = als_cfg.weights
    reg_param = float(als_cfg.reg_param)
    test_ratio = float(als_cfg.test_ratio)
    cold_start_strategy = als_cfg.cold_start_strategy

    ucf_cfg = cfg.route.ucf
    ucf_topn = ucf_cfg.ann_search.top_n
    ucf_route = ucf_cfg.name

    icf_cfg = cfg.route.icf
    icf_topn = icf_cfg.ann_search.top_n
    icf_route = icf_cfg.name
    icf_recent_n = icf_cfg.recent_n

    # 预定义列,中间数据流转用
    # similar_id_col = 'similar_ids'
    # similar_score_col = 'similar_scores'
    rating_col ='rating'

    # todo: 换成jdbc读取
    spark = _init_spark()
    input_df = data_loader._read_data_test(cols=[user_col, item_col, 'is_exposure', 'exposure_timestamp', 'is_click', 'click_timestamp', 'is_praise', 'is_comment'], spark=spark,
                                           scale=True)

    df_ratings = build_rating(input_df, weights, output_col=rating_col, filter_expr=filter_expr)

    df_behavior = get_user_history(df_ratings, user_col, item_col, rating_col, time_col=ts_col)

    u_emb_path, i_emb_path = get_user_item_embedding(df_ratings, user_col, item_col, rank=rank, max_iter=max_iter, reg_param=reg_param,
                            test_ratio=test_ratio, rating_col=rating_col, cold_start_strategy=cold_start_strategy)

    df_simliar_user = _read_parquet_data(u_emb_path, spark)
    df_simliar_item = _read_parquet_data(i_emb_path, spark)
    u_similar_path = distribute_ann_search_faiss(df_simliar_user, top_n=ucf_topn, id_col=user_col, recall_partition=ucf_route, feature_col='features')
    i_similar_path = distribute_ann_search_faiss(df_simliar_item, top_n=icf_topn, id_col=item_col, recall_partition=icf_route, feature_col='features')

    ucf_save_path = ucf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=ucf_cfg.limit, ann_search_path=u_similar_path,
                        recall_partition=ucf_route)

    icf_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=icf_cfg.limit, ann_search_path=i_similar_path,
                        recall_partition=icf_route, recent_n=icf_recent_n)

    df_recall_result_paths = [ucf_save_path, icf_save_path]

    df_merge = merge_recall_routes(df_recall_result_paths, output_cols, spark)

    # df_merge.toPandas().to_excel('/tmp/11.xlsx')
    save_path = 'file://' + osp.join(PathConfig.DATA_DIR, 'recall_result')
    df_merge.write.mode('overwrite').parquet(save_path)

    def remove_persist():
        # todo: 去除磁盘中的中间数据
        import shutil
        pass

    # # todo: 写入逻辑
    # _save(df_merge, output_cols, table, mode='overwrite')


def restore():
    output_cols = ['dt', 'user_id', 'post_list', 'recall_partition', 'create_time', 'update_time']
    table = None
    iteration = 'recall_als_2507'
    dt = '2025-07-01'

    cfg = _read_config(iteration)

    data_cfg = cfg.data
    user_col = data_cfg.input_cols.user_col
    item_col = data_cfg.input_cols.item_col
    ts_col = data_cfg.input_cols.click_ts_col

    filter_expr = data_cfg.interest_expr

    als_cfg = cfg.als
    rank = int(als_cfg.rank)
    max_iter = int(als_cfg.max_iter)
    weights = als_cfg.weights
    reg_param = float(als_cfg.reg_param)
    test_ratio = float(als_cfg.test_ratio)
    cold_start_strategy = als_cfg.cold_start_strategy

    ucf_cfg = cfg.route.ucf
    ucf_topn = ucf_cfg.ann_search.top_n
    ucf_route = ucf_cfg.name

    icf_cfg = cfg.route.icf
    icf_topn = icf_cfg.ann_search.top_n
    icf_route = icf_cfg.name
    icf_recent_n = icf_cfg.recent_n

    # 预定义列,中间数据流转用
    # similar_id_col = 'similar_ids'
    # similar_score_col = 'similar_scores'
    rating_col = 'rating'

    # todo: 换成jdbc读取
    spark = _init_spark()

    input_df = data_loader._read_data_test(cols=[user_col, item_col, 'is_exposure', 'exposure_timestamp', 'is_click', 'click_timestamp', 'is_praise', 'is_comment'], spark=spark,
                                           scale=True)

    df_ratings = build_rating(input_df, weights, output_col=rating_col, filter_expr=filter_expr)

    df_behavior = get_user_history(df_ratings, user_col, item_col, rating_col, time_col=ts_col)


    u_similar_path = '/home/ec2-user/chengliang/muslim_reco_recall/data/similar_candidate_for_ucf'
    i_similar_path = '/home/ec2-user/chengliang/muslim_reco_recall/data/similar_candidate_for_icf'

    ucf_save_path = ucf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=ucf_cfg.limit, ann_search_path=u_similar_path,
                        recall_partition=ucf_route)

    icf_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=icf_cfg.limit, ann_search_path=i_similar_path,
                        recall_partition=icf_route, recent_n=icf_recent_n)

    df_recall_result_paths = [ucf_save_path, icf_save_path]

    df_merge = merge_recall_routes(df_recall_result_paths, output_cols, spark)

    # df_merge.toPandas().to_excel('/tmp/11.xlsx')
    save_path = 'file://' + osp.join(PathConfig.DATA_DIR, 'recall_result')
    df_merge.write.mode('overwrite').parquet(save_path)
    print(f"merge done, save: {save_path}")


def test_hive_conn():
    from recall.core.data_loader import _read_data_hive

    df = _read_data_hive()


if __name__ == '__main__':

    # 召回pipeline
    # run()

    # restore()

    test_hive_conn()

    # 计算ucf召回列表

    """
    300万id, 10维向量, 耗时19min43s
    """
