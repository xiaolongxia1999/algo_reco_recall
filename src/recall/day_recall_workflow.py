# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 19:53
@Description: 
"""

import json
import argparse
import os.path
import os.path as osp

import numpy as np
from pyspark.sql import functions as F

import utils.common_util
from spark_util import _init_spark
from recall.core.als import get_user_item_embedding, build_rating
from recall.core.ann_search import distribute_ann_search_faiss
from recall.route.ucf import ucf
from recall.route.icf import icf
from recall.core.word2vec import n2v
from conf.system import PathConfig
from recall.core import data_loader
from recall.core import metric
from utils import hive_util
from utils import date_util
from utils.time_util import timing
from lib import log


# def _parse_args():
#     """解析输入参数"""
#     parser = argparse.ArgumentParser()
#     parser.add_argument('--iteration', type=str, required=True, help='迭代版本，示例: recall_als_2507')
#     parser.add_argument('--dt', type=str, required=True, help='任务执行日期')
#     parser.add_argument('--days', type=int, required=True, help='行为日志使用的天数, dt日期往前推days天')
#     args = parser.parse_args()
#     return args


def _parse_args():
    """解析输入参数"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration', default='recall_als_2507',type=str, required=False, help='迭代版本，示例: recall_als_2507')
    parser.add_argument('--dt', default='2025-07-18', type=str, required=False, help='任务执行日期')
    args = parser.parse_args()
    return args


def _log_args():
    """打印输入参数"""
    log.logger.debug('===== input args =====')
    for k, v in args.__dict__.items():
        log.logger.info(f'{k}: {v}')
    log.logger.info('')


def build_data(spark, row_num, vec_dim, cols):
    id_col, vec_col = tuple(cols)
    arr = np.random.random(row_num * vec_dim).reshape((row_num, vec_dim)).tolist()
    ids = np.random.randint(0, row_num, row_num).astype(str).tolist()
    arr1 = list(zip(ids, arr))
    df = spark.sparkContext.parallelize(arr1).toDF(cols)
    df = df.withColumn(id_col, F.col(id_col).cast('string'))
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


def run(iteration, dt):
    spark = _init_spark()

    # 读取配置
    cfg = _read_config(iteration)

    data_cfg = cfg.data
    user_col = data_cfg.input_cols.user_col
    item_col = data_cfg.input_cols.item_col
    ts_col = data_cfg.input_cols.click_ts_col
    filter_expr = data_cfg.interest_expr
    days = data_cfg.sample_days

    als_cfg = cfg.als
    rank = int(als_cfg.rank)
    max_iter = int(als_cfg.max_iter)
    weights = als_cfg.weights
    reg_param = float(als_cfg.reg_param)
    test_ratio = float(als_cfg.test_ratio)
    cold_start_strategy = als_cfg.cold_start_strategy

    n2v_params = cfg.node2vec

    ucf_cfg = cfg.route.ucf
    ucf_topn = ucf_cfg.ann_search.top_n
    ucf_route = ucf_cfg.name

    icf_cfg = cfg.route.icf
    icf_topn = icf_cfg.ann_search.top_n
    icf_route = icf_cfg.name
    icf_recent_n = icf_cfg.recent_n

    n2v_cfg = cfg.route.node2vec
    n2v_topn = n2v_cfg.ann_search.top_n
    n2v_route = n2v_cfg.name
    n2v_recent_n = n2v_cfg.recent_n

    table = cfg.save.table

    # 预定义列,中间数据流转用
    rating_col ='rating'

    spark = _init_spark()
    conn, _ = hive_util.get_connection()
    output_cols = cfg.save.output_cols

    start = date_util.date_minus(dt, days, fmt='%Y-%m-%d')
    end = date_util.date_minus(dt, 1, fmt='%Y-%m-%d')   # 执行任务日期的前一天
    log.logger.info(f"sample source date range: start {start}, end {end}")
    sql = f"select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '{start}' and '{end}') and is_click=1 "
    schema = "trace_id string,user_id bigint,post_id string,exposure_timestamp bigint,is_click int,click_timestamp bigint,is_praise int,is_comment int"
    log.logger.info("start load data...")
    input_df = data_loader._read_data_hive_single(sql, spark=spark, schema=schema, logger=log.logger)
    # input_df = input_df.cache()

    if filter_expr:
        input_df = input_df.where(filter_expr)
    log.logger.info(f"input data count: {input_df.count()}")

    df_ratings = build_rating(input_df, weights, output_col=rating_col, groupby=[user_col, item_col])

    df_behavior = get_user_history(df_ratings, user_col, item_col, rating_col, time_col=ts_col)

    u_emb_path, i_emb_path = get_user_item_embedding(df_ratings, user_col, item_col, rank=rank, max_iter=max_iter, reg_param=reg_param,
                            test_ratio=test_ratio, rating_col=rating_col, cold_start_strategy=cold_start_strategy)

    i_emb_n2v_path = n2v(df_behavior, col='item_list', n2v_params=n2v_params, output_cols=[item_col, 'features'])

    u_similar_path = distribute_ann_search_faiss(u_emb_path, top_n=ucf_topn, id_col=user_col, recall_partition=ucf_route, feature_col='features', spark=spark)
    i_similar_path = distribute_ann_search_faiss(i_emb_path, top_n=icf_topn, id_col=item_col, recall_partition=icf_route, feature_col='features', spark=spark)
    i_similar_n2v_path = distribute_ann_search_faiss(i_emb_n2v_path, top_n=n2v_topn, id_col=item_col, recall_partition=n2v_route, feature_col='features', spark=spark)


    ucf_save_path = ucf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=ucf_cfg.limit, ann_search_path=u_similar_path,
                        recall_partition=ucf_route)

    icf_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=icf_cfg.limit, ann_search_path=i_similar_path,
                        recall_partition=icf_route, recent_n=icf_recent_n)

    # n2v召回: n2v的item embedding + icf召回方式
    n2v_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=n2v_cfg.limit, ann_search_path=i_similar_n2v_path,
                        recall_partition=n2v_route, recent_n=n2v_recent_n)


    df_recall_result_paths = [ucf_save_path, icf_save_path, n2v_save_path]
    df_merge = merge_recall_routes(df_recall_result_paths, output_cols, spark)

    save_path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')
    df_merge.write.mode('overwrite').parquet(save_path)

    def evaluate():
        df_hist_seq = df_behavior.select(user_col, 'item_list')
        @F.udf(returnType='array<string>')
        def get_array(c):
            if not c:
                return []
            try:
                dic = json.loads(c)
                return [k for k,v in sorted(dic.items(), key=lambda x: x[1], reverse=True)]
            except:
                return []

        for path in df_recall_result_paths:
            recall_name = os.path.basename(path)
            df = spark.read.parquet(path).withColumn('recall_list', get_array('post_list'))
            joined = df_hist_seq.join(df, on=user_col, how='left')
            pdf_summary = metric.summary(joined, truth_col='item_list', prediction_col='recall_list', ndcg_k=None, top_ks=[10, 50, 100])
            log.logger.info(f"recall partition metrics, [{recall_name}]: ")
            log.logger.info(pdf_summary)

    evaluate()

    @timing
    def save(input_path, to):
        cols = cfg.save.output_cols
        partition_col = cfg.save.partition_col
        df = spark.read.parquet(input_path).select(cols)
        pdf = df.toPandas()
        na_counts = pdf.isna().sum()
        log.logger.info(f"na counts: {na_counts}")
        log.logger.info(f"finish collect data! start insert into `{to}` ")
        data_loader._save_by_batch(pdf, to, cols, partition_col, dt, conn, batch_size=10000, logger=log.logger)

        log.logger.info(f"save table succeed! insert {pdf.shape[0]} rows")

    save(save_path, table)

    conn.close()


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

    save_path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')
    df_merge.write.mode('overwrite').parquet(save_path)
    log.logger.info(f"merge done, save: {save_path}")


def evaluate():

    iteration = 'recall_als_2507'
    rating_col = 'rating'
    truth_col = 'item_list'
    prediction_col = 'post_list'

    cfg = _read_config(iteration)

    data_cfg = cfg.data
    user_col = data_cfg.input_cols.user_col
    item_col = data_cfg.input_cols.item_col
    ts_col = data_cfg.input_cols.click_ts_col

    als_cfg = cfg.als
    weights = als_cfg.weights
    filter_expr = data_cfg.interest_expr

    spark = _init_spark()
    input_df = data_loader._read_data_test(cols=[user_col, item_col, 'is_exposure', 'exposure_timestamp', 'is_click', 'click_timestamp', 'is_praise', 'is_comment'], spark=spark,
                                           scale=False)

    df_ratings = build_rating(input_df, weights, output_col=rating_col, filter_expr=filter_expr)

    df_behavior = get_user_history(df_ratings, user_col, item_col, rating_col, time_col=ts_col)
    df_behavior = df_behavior.withColumn(user_col, F.col(user_col).cast('string'))

    ucf_save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'ucf', 'ucf')
    icf_save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'icf', 'icf')
    n2v_save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'icf', 'node2vec')

    paths = [ucf_save_path, icf_save_path, n2v_save_path]

    @F.udf(returnType='array<string>')
    def prediction(s):
        dic = json.loads(s)
        return list(dic.keys())
        #
        # try:
        #     dic = json.loads(s)
        #     return list(dic.keys())
        # except:
        #     return []

    for path in paths:
        route = os.path.basename(path)
        df = spark.read.parquet(path).select(user_col, prediction_col)
        df = df.withColumn(prediction_col, prediction(prediction_col))
        joined = df_behavior.join(df, on=user_col, how='inner').select(df_behavior[user_col], truth_col, prediction_col)

        _summary = metric.summary(joined, truth_col=truth_col, prediction_col=prediction_col)
        log.logger.info(f"route [{route}] summary:\n{_summary}")


def test_hive_conn():
    # todo: spark通过hive-jdbc连不上，就用spark+pyhive(自己实现本地jdbc读取)
    from recall.core.data_loader import _read_data_hive

    import os
    log.logger.info(os.environ['JAVA_HOME'])
    df = _read_data_hive()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("PySpark HiveServer2 Connection") \
        .config("spark.driver.extraClassPath", "/Users/yalla/PycharmProjects/muslim_reco_recall/lib/jar/hive-jdbc-2.1.1-cdh6.3.2.jar") \
        .getOrCreate()

    # JDBC 连接参数
    jdbc_url = "jdbc:hive2://172.28.22.53:10000/default"
    connection_properties = {
        "user": "ai_muslim_v202507",
        "password": "ai_muslim_1234",
        "driver": "org.apache.hive.jdbc.HiveDriver"
    }

    # 读取表
    df = spark.read.jdbc(
        url=jdbc_url,
        table="dwd_muslim.dwd_muslim_kafka__ch_user_keep_incr",
        properties=connection_properties
    )

    df.show()


def read_hive(path):
    from pyhive import hive
    import pandas as pd
    from utils import common_util

    path = os.path.join(PathConfig.CONF_DIR, 'common.yaml')
    hive_props = common_util.read_yml_as_dict(path)['hive']

    jdbc_url = hive_props.pop('jdbc_url')
    host, port = jdbc_url.split('//', maxsplit=1)[1].rsplit('/', maxsplit=1)[0].split(':')
    hive_props.update({'host': host, 'port': port})
    conn = hive.connect(**hive_props, auth='LDAP')

    sql = """
    select * from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr 
    where dt='2025-07-16'                  
    limit 1
    """

    df = pd.read_sql(sql, conn)

    conn.close()

def test_insert():
    # 测试写入
    spark = _init_spark()
    dt = '2025-07-19'
    path = os.path.join(PathConfig.CONF_DIR, 'biz_conf', 'recall_als_2507', 'train.yaml')
    cfg = utils.common_util.read_yml_as_dict(path)
    conn, hive_props = hive_util.get_connection()

    @timing
    def save(input_path, to):
        cols = cfg.save.output_cols
        partition_col = cfg.save.partition_col
        df = spark.read.parquet(input_path).select(cols) #.limit(20000)

        # spark.sql("SET hive.exec.dynamic.partition=true")
        # spark.sql("SET hive.exec.dynamic.partition.mode=nonstrict")
        # jdbc_url = "jdbc:hive2://backend_prod_ai:Vrckhs_I2eW8__qa:nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com:10000/?auth=LDAP"
        # properties = {
        #     "user": "backend_prod_ai",
        #     "password": "Vrckhs_I2eW8__qa",
        #     "driver": "org.apache.hive.jdbc.HiveDriver"
        # }
        # df.createOrReplaceTempView("temp_view")
        # spark.sql(f"""
        # INSERT OVERWRITE TABLE jdbc.`{jdbc_url}`.{to}  PARTITION({partition_col}='{dt}')
        # SELECT * FROM temp_view
        # """)
        pdf = df.fillna('').toPandas()
        log.logger.info(f"load succeed, size: {pdf.shape[0]}")

        # 创建连接
        # data_loader._save_by_row(pdf, to, cols, partition_col, dt, conn)
        data_loader._save_by_batch(pdf, to, cols, partition_col, dt, conn, batch_size=10000, logger=log.logger)
        # data_loader._save(pdf, table=to, cols=cols, partition_col=partition_col, dt=dt, engine=engine)
        log.logger.info(f"save table succeed! insert {pdf.shape[0]} rows")

    save_path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')
    table = 'ai_muslim.ai_muslim_algo_rec_recall_post_list'
    save(save_path, table)
    log.logger.info('save table succeed!')
    conn.close()


def test_spark():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder
             .config("spark.jars", "/home/ec2-user/chengliang/miniconda3/envs/test_spark/lib/python3.7/site-packages/pyspark/jars/hive-jdbc-1.2.1.spark2.jar")
             .enableHiveSupport()
             .getOrCreate())
    input_path = 'file:/home/ec2-user/chengliang//muslim_reco_recall/data/result/merged'
    dt = '2025-07-20'
    to = 'ai_muslim.ai_muslim_algo_rec_recall_post_list'
    partition_col = 'dt'
    cols = ['user_id', 'post_list', 'recall_partition', 'create_time', 'update_time']
    # df = spark.read.parquet(input_path).select(cols).limit(150)

    jdbc_url = "jdbc:hive2://nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com:10000/?auth=LDAP;hive.server2.protocol.version=v6"
    properties = {
        "user": "backend_prod_ai",
        "password": "Vrckhs_I2eW8__qa",
        "driver": "org.apache.hive.jdbc.HiveDriver"  # 必须准确
    }

    df = spark.read \
        .jdbc(url=jdbc_url,
              table="(SELECT * from ai_muslim.ai_muslim_algo_rec_recall_post_list limit 1 ) tmp",  # 简单测试查询
              properties=properties)

    # df.write.jdbc(jdbc_url, table=to, mode='append', properties=properties)
    #
    # df.write \
    #     .format("jdbc") \
    #     .option("url", jdbc_url) \
    #     .option("dbtable", to) \
    #     .option("user", properties["user"]) \
    #     .option("password", properties["password"]) \
    #     .mode("append") \
    #     .save()
    #
    # df.write.jdbc(table=to, mode="append")
    #
    # df.createOrReplaceTempView("temp_view")
    # spark.sql(f"""
    # INSERT OVERWRITE TABLE {to}  PARTITION({partition_col}='{dt}')
    # SELECT * FROM temp_view
    # """)
    #
    # df.createOrReplaceTempView("temp_view")
    # spark.sql(f"""
    # INSERT OVERWRITE TABLE jdbc.`{jdbc_url}`.{to}  PARTITION({partition_col}='{dt}')
    # SELECT * FROM temp_view
    # """)

if __name__ == '__main__':

    log.init_logger('spark')

    args = _parse_args()
    _log_args()

    # 召回pipeline
    run(args.iteration, args.dt)

    # restore()

    # # 评估
    # evaluate()

    # test_hive_conn()

    # test_insert()

    # test_spark()

    """
    300万id, 10维向量, 耗时19min43s
    """
