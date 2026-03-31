# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/14 19:53
@Description: 
"""
import datetime
import json
import argparse
import os.path
import os.path as osp
import shutil
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from spark_util import _init_spark
from recall.core.als import als_implicit_params_from_cfg, build_rating, get_user_item_embedding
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
from utils.common_util import decompress_from_gzip_base64
from utils.alarm_util import gen_alarm


def _parse_args():
    """解析输入参数"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration',type=str, required=True, help='迭代版本，示例: recall_als_2507')
    parser.add_argument('--dt', type=str, required=True, help='任务执行日期')
    parser.add_argument('--reload_datasource', action='store_true', help='是否重载数据')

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
    save_path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')
    df_recall.write.mode('overwrite').parquet(save_path)
    return save_path


def _read_config(iteration):
    from utils import common_util
    cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    config = common_util.read_yml_as_dict(cf_path)
    return config


def get_user_history(df, id_col, item_col, rating_col, time_col):
    df = df.fillna('-', subset=[time_col])

    agg_exprs = []
    agg_cols = [item_col, rating_col, time_col]
    for col in agg_cols:
        expr = F.collect_list(F.col(col)).alias(col)
        agg_exprs.append(expr)
    df_user_hist = df.groupby(id_col).agg(*agg_exprs)
    df_user_hist = df_user_hist.withColumnRenamed(item_col, 'item_list')
    return df_user_hist


@timing
def run(iteration, dt):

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
    output_cols = cfg.save.output_cols

    start = date_util.date_minus(dt, days, fmt='%Y-%m-%d')
    end = date_util.date_minus(dt, 1, fmt='%Y-%m-%d')   # 执行任务日期的前一天
    log.logger.info(f"sample source date range: start {start}, end {end}")

    def load_data():
        sql = f"select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '{start}' and '{end}') and is_click=1 "
        schema = "trace_id string,user_id bigint,post_id string,exposure_timestamp bigint,is_click int,click_timestamp bigint,is_praise int,is_comment int"
        log.logger.info("start load data...")
        conn, _ = hive_util.get_connection()
        input_df = data_loader._read_data_hive_single(sql, conn=conn, spark=spark, schema=schema, logger=log.logger)
        conn.close()
        if filter_expr:
            input_df = input_df.where(filter_expr)
        log.logger.info(f"input data count: {input_df.count()}")
        return input_df

    input_df = load_data()
    log.logger.info("load data done!")

    df_ratings = build_rating(input_df, weights, output_col=rating_col, groupby=[user_col, item_col])
    log.logger.info("build rating matrix done!")

    df_behavior = get_user_history(df_ratings, user_col, item_col, rating_col, time_col=ts_col)
    log.logger.info("get user behavior history done!")

    implicit_prefs, alpha = als_implicit_params_from_cfg(als_cfg)
    u_emb_path, i_emb_path = get_user_item_embedding(
        df_ratings, user_col, item_col, rank=rank, max_iter=max_iter, reg_param=reg_param,
        test_ratio=test_ratio, rating_col=rating_col, cold_start_strategy=cold_start_strategy,
        implicit_prefs=implicit_prefs, alpha=alpha,
    )
    log.logger.info(f"train als done!")

    i_emb_n2v_path = n2v(df_behavior, col='item_list', n2v_params=n2v_params, output_cols=[item_col, 'features'])
    log.logger.info(f"train node2vec done!")

    u_similar_path = distribute_ann_search_faiss(u_emb_path, top_n=ucf_topn, id_col=user_col, recall_partition=ucf_route, feature_col='features', spark=spark)
    i_similar_path = distribute_ann_search_faiss(i_emb_path, top_n=icf_topn, id_col=item_col, recall_partition=icf_route, feature_col='features', spark=spark)
    i_similar_n2v_path = distribute_ann_search_faiss(i_emb_n2v_path, top_n=n2v_topn, id_col=item_col, recall_partition=n2v_route, feature_col='features', spark=spark)
    log.logger.info(f"ann search done!")


    ucf_save_path = ucf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=ucf_cfg.limit, ann_search_path=u_similar_path,
                        recall_partition=ucf_route)
    log.logger.info(f"ucf recall done!")

    icf_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=icf_cfg.limit, ann_search_path=i_similar_path,
                        recall_partition=icf_route, recent_n=icf_recent_n)
    log.logger.info(f"icf recall done!")

    # n2v召回: n2v的item embedding + icf召回方式
    n2v_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=n2v_cfg.limit, ann_search_path=i_similar_n2v_path,
                        recall_partition=n2v_route, recent_n=n2v_recent_n)
    log.logger.info(f"node2vec recall done!")

    df_recall_result_paths = [ucf_save_path, icf_save_path, n2v_save_path]
    save_path = merge_recall_routes(df_recall_result_paths, output_cols, spark)
    log.logger.info(f"merge recall routes done!")

    log.logger.info('start evaluate...')
    metric_path = evaluate(df_behavior, user_col, df_recall_result_paths, iteration)
    log.logger.info('evaluate done!')


    # 追加前15天召回结果列表
    save_path1 = osp.join(PathConfig.DATA_DIR, 'result', 'merged1')
    def _merge_yesterday():
        keep_max_days = 30
        from pyspark.sql.window import Window
        start = date_util.date_minus(datetime.date.today().strftime('%Y-%m-%d'),1)
        end = date_util.date_minus(datetime.date.today().strftime('%Y-%m-%d'),keep_max_days)
        sql_t1 = f""" select * from {table} where dt between '{start}' and '{end}' """
        cols = cfg.save.output_cols = cfg.save.partition_col
        schema = "user_id string,post_list string,recall_partition string,create_time string,update_time string,dt string"
        log.logger.info("start load data...")
        conn, _ = hive_util.get_connection()
        df_yesterday = data_loader._read_data_hive_single(sql_t1, conn=conn, spark=spark, schema=schema, logger=log.logger) \
                        .select(cols)
        df_incre = spark.read.parquet(save_path).select(cols)

        df_yesterday = df_yesterday.withColumn('flag', F.lit(0))
        df_incre = df_incre.withColumn('flag', F.lit(1))

        df_all = df_incre.union(df_yesterday)

        window = Window.partitionBy('user_id').orderBy(F.desc('flag'))
        df_all = df_all.withColumn('rank', F.row_number().over(window)  )

        # 新结果覆盖老召回结果、写入原保存文件
        df_filter = df_all.filter(F.expr('rank == 1'))
        df_res = df_filter.drop(['rank', 'flag'])
        df_res.write.mode('overwrite').parquet(save_path1)

        date_list = pd.date_range(start, end, freq='D').strftime('%Y-%m-%d').values.tolist()
        date_list_desc = [i for i in sorted(date_list, reverse=True)]
        return df_res, date_list_desc

    df_res, dt_list = _merge_yesterday()

    log.logger.info(f"merge yesterday count! {df_res.count()}")
    log.logger.info(f"merge yesterday count! {df_res.select('user_id').distinct().count()}")


    # log.logger.info("start write hive...")
    # save(save_path1, table, cfg, dt_list, spark)
    # log.logger.info("write hive done!")


    def remove_persist():
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'middle', 'similar_candidate'))
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'middle', 'vectors'))
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'merged'))
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'merged1'))
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'ucf', 'ucf'))
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'icf', 'icf'))
        shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'icf', 'node2vec'))
        log.logger.info('remove directory done!')
    remove_persist()
    log.logger.info("Finished all task!")

    gen_alarm(metric_path, ['recall'], iteration=iteration)

@timing
def evaluate(df_behavior, user_col, df_recall_result_paths, iteration):
    df_hist_seq = df_behavior.select(user_col, 'item_list')

    @F.udf(returnType='array<string>')
    def get_array(c):
        if not c:
            return []
        try:
            dic = json.loads(decompress_from_gzip_base64(c))
            return [k for k,v in sorted(dic.items(), key=lambda x: x[1], reverse=True)]
        except:
            return []

    summaries = []
    routes = {}
    for path in df_recall_result_paths:
        recall_name = os.path.basename(path)
        df = df_behavior.sparkSession.read.parquet(path).withColumn('recall_list', get_array('post_list'))
        joined = df_hist_seq.join(df, on=user_col, how='left')
        pdf_summary = metric.summary(joined, truth_col='item_list', prediction_col='recall_list', ndcg_k=None, top_ks=[10, 50, 100])
        pdf_summary['route'] = recall_name
        pdf_summary['name'] = pdf_summary.index
        pdf_summary = pdf_summary[['route', 'name', 'metric(%)']].sort_values(by=['route', 'name'], ascending=True)
        routes[recall_name] = pdf_summary
        summaries.append(pdf_summary)

    for recall_name in routes:
        log.logger.info(f"recall partition metrics, [{recall_name}]: ")
        log.logger.info(routes[recall_name])

    summary_all = pd.concat(summaries, axis=0)
    os.makedirs(osp.join(PathConfig.DATA_DIR, 'middle', 'metric'), exist_ok=True)
    current_time = date_util.current_time()
    path = osp.join(PathConfig.DATA_DIR, 'middle', 'metric', f'{current_time}.{iteration}.xlsx')
    summary_all.to_excel(path, index=False)
    log.logger.info(f"save metrics done! at: {path}")
    return path


@timing
def save(input_path, to, cfg, dt_list, spark=None):
    cols = cfg.save.output_cols
    partition_col = cfg.save.partition_col
    df = spark.read.parquet(input_path).select(cols)
    # todo: driver扛不住，方案一:可能需要对input_path使用polar读取，后写入hive；方案二：保留最多30天召回结果
    pdf = df.toPandas()
    na_counts = pdf.isna().sum()
    log.logger.info(f"na counts: {na_counts}")
    log.logger.info(f"finish collect data! start insert into `{to}` ")
    conn, _ = hive_util.get_connection()
    data_loader._save_by_batch_multi_days(pdf, to, cols, partition_col, dt_list, conn, batch_size=5000, logger=log.logger)
    conn.close()
    log.logger.info(f"save table succeed! insert {pdf.shape[0]} rows")


def restore(iteration, dt):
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

    save_path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')
    table = cfg.save.table
    save(save_path, table, cfg, dt, spark=spark)


def run_eval(iteration, dt):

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
    output_cols = cfg.save.output_cols

    start = date_util.date_minus(dt, days, fmt='%Y-%m-%d')
    end = date_util.date_minus(dt, 1, fmt='%Y-%m-%d')   # 执行任务日期的前一天
    log.logger.info(f"sample source date range: start {start}, end {end}")
    sql = f"select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '{start}' and '{end}') and is_click=1 "
    schema = "trace_id string,user_id bigint,post_id string,exposure_timestamp bigint,is_click int,click_timestamp bigint,is_praise int,is_comment int"
    log.logger.info("start load data...")
    conn, _ = hive_util.get_connection()
    input_df = data_loader._read_data_hive_single(sql, conn=conn, spark=spark, schema=schema, logger=log.logger)
    conn.close()
    # input_df = input_df.cache()

    if filter_expr:
        input_df = input_df.where(filter_expr)
    log.logger.info(f"input data count: {input_df.count()}")

    df_ratings = build_rating(input_df, weights, output_col=rating_col, groupby=[user_col, item_col])

    df_behavior = get_user_history(df_ratings, user_col, item_col, rating_col, time_col=ts_col)


    ucf_save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'ucf', 'ucf')
    icf_save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'icf', 'icf')
    n2v_save_path = os.path.join(PathConfig.DATA_DIR, 'result', 'icf', 'node2vec')

    log.logger.info(f"start evaluate data...")
    df_recall_result_paths = [ucf_save_path, icf_save_path, n2v_save_path]
    evaluate(df_behavior, user_col, df_recall_result_paths)
    log.logger.info(f"finish evaluate data!")


if __name__ == '__main__':

    log.init_logger('spark')

    args = _parse_args()
    _log_args()

    # # # 召回pipeline
    # run(args.iteration, args.dt)

    try:
        run(args.iteration, args.dt)
    except Exception as e:
        log.logger.error(e)
        pass
        # gen_alarm(None, ['recall'])

    """
    300万id, 10维向量, 耗时19min43s
    """
