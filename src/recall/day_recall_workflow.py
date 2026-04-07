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
import polars as pl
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
from utils.doris_cfg_util import doris_read_props, doris_write_props
from utils.spark_util import DorisHelper
from utils.time_util import timing
from lib import log
from utils.common_util import decompress_from_gzip_base64
from utils.alarm_util import gen_alarm, USER_EFFECTIVE_METRIC_NAME
from utils import common_util


def _parse_args():
    """解析输入参数"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration',type=str, required=True, help='迭代版本，示例: recall_als_2507')
    parser.add_argument('--dt', type=str, required=True, help='任务执行日期')
    parser.add_argument('--reload_datasource', action='store_true', help='是否重载数据')
    parser.add_argument('--restore', action='store_true', help='恢复最后一步:写入数据,必须制定metric path')
    parser.add_argument('--metric_path', type=str, help='各召回评估指标路径')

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


# Doris 召回结果表：中间 txt 表与正式表（告警与指标 xlsx 仅使用正式表）
DORIS_RECALL_POST_LIST_TXT = 'muslim.ai_muslim.ai_muslim_algo_rec_recall_post_list_txt'
DORIS_RECALL_POST_LIST = 'ai_muslim.ai_muslim_algo_rec_recall_post_list'


def doris_recall_post_list_user_stats_pdf(spark, dt, user_col):
    """
    按 args 传入的 dt 查询 Doris：两张表均按 recall_partition 统计去重用户数并打日志；
    仅正式表 ai_muslim.ai_muslim_algo_rec_recall_post_list 的结果写入指标与钉钉告警（与各路 recall_partition 对齐）。
    """
    common_cfg = _read_config(read_common=True)
    doris_cfg = doris_read_props(common_cfg)
    helper = DorisHelper(spark, doris_cfg)
    db = doris_cfg['database']
    dt_lit = str(dt).replace("'", "''")
    uid = str(user_col).replace('`', '')
    main_rows = []

    for tbl, desc in (
        (DORIS_RECALL_POST_LIST_TXT, 'Doris 中间表(txt)'),
        (DORIS_RECALL_POST_LIST, 'Doris 正式表'),
    ):
        sql_grp = (
            f'SELECT recall_partition, COUNT(DISTINCT `{uid}`) AS user_cnt '
            f'FROM {tbl} WHERE dt = \'{dt_lit}\' '
            f'GROUP BY recall_partition ORDER BY recall_partition'
        )
        df_grp = helper.doris_jdbc_read(sql_grp, is_table=False, database=db, use_port=True)
        rows = df_grp.collect()
        log.logger.info(f'{desc} 按 recall_partition 统计去重用户数, dt={dt}, table={tbl}')
        for r in rows:
            log.logger.info(
                f"  recall_partition={r['recall_partition']}, user_cnt={r['user_cnt']}"
            )

        sql_tot = (
            f'SELECT COUNT(DISTINCT `{uid}`) AS user_cnt FROM {tbl} WHERE dt = \'{dt_lit}\''
        )
        df_tot = helper.doris_jdbc_read(sql_tot, is_table=False, database=db, use_port=True)
        one = df_tot.first()
        total_cnt = int(one['user_cnt']) if one is not None and one['user_cnt'] is not None else 0
        log.logger.info(f'{desc} 当日全表去重用户总数: {total_cnt}')

        if tbl == DORIS_RECALL_POST_LIST_TXT:
            main_rows = rows

    records = [
        {
            'route': str(r['recall_partition']),
            'name': USER_EFFECTIVE_METRIC_NAME,
            'metric(%)': str(int(r['user_cnt'])),
        }
        for r in main_rows
    ]
    return pd.DataFrame(records)


def append_recall_user_stats_to_metric_excel(metric_path, user_stats_pdf):
    """将生效用户数指标追加到评估 xlsx；若已存在同名指标行则先删除再写入，避免重复跑任务叠行。"""
    if user_stats_pdf is None or user_stats_pdf.empty:
        return
    exist = pd.read_excel(metric_path)
    exist = exist[exist['name'] != USER_EFFECTIVE_METRIC_NAME]
    merged = pd.concat([exist, user_stats_pdf], ignore_index=True)
    merged.to_excel(metric_path, index=False)


def log_merged_recall_partition_user_stats(spark, merged_path, user_col):
    """
    对 merge 后的 parquet（save_path）按 recall_partition 分组，统计行数与 user 去重数。
    """
    df = spark.read.parquet(merged_path)
    stats = (
        df.groupBy('recall_partition')
        .agg(
            F.count(F.lit(1)).alias('row_cnt'),
            F.countDistinct(F.col(user_col)).alias('user_id_distinct'),
        )
        .orderBy('recall_partition')
    )

    rs = stats.collect()
    log.logger.info(f'merged recall_partition user stats, path={merged_path}')
    for row in rs:
        log.logger.info(
            f"recall_partition={row['recall_partition']}, row_cnt={row['row_cnt']}, "
            f"user_id_distinct={row['user_id_distinct']}"
        )
    tot = df.agg(
        F.count(F.lit(1)).alias('row_cnt'),
        F.countDistinct(F.col(user_col)).alias('user_id_distinct'),
    ).first()
    log.logger.info(
        f'merged total: row_cnt={tot["row_cnt"]}, user_id_distinct={tot["user_id_distinct"]}'
    )


def _read_config(iteration=None, read_common=False):
    if iteration:
        cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    elif read_common:
        cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
    else:
        raise Exception('empty iteration and read_common value')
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


def remove_persist():
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'middle', 'similar_candidate'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'middle', 'vectors'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'merged'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'merged1'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'ucf', 'ucf'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'icf', 'icf'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, 'result', 'icf', 'node2vec'))
    log.logger.info('remove directory done!')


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
        # sql = f"select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '{start}' and '{end}') and is_click=1 "

        sql = f"select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '{start}' and '{end}') and is_click=1 limit 1000"

        log.logger.info("start load data...")

        common_cfg = _read_config(read_common=True)
        doris_cfg = doris_read_props(common_cfg)
        db = doris_cfg['database']
        helper = DorisHelper(spark, doris_cfg)
        input_df = helper.doris_jdbc_read(sql, is_table=False, database=db, use_port=True)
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
    log_merged_recall_partition_user_stats(spark, save_path, user_col)
    log.logger.info(f"merge recall routes done!")

    log.logger.info('start evaluate...')
    metric_path = evaluate(df_behavior, user_col, df_recall_result_paths, iteration)
    log.logger.info('evaluate done!')

    log.logger.info("start write hive...")
    # save(save_path, table, cfg, dt, spark)
    load_and_save(iteration, dt)
    log.logger.info("write hive done!")
    remove_persist()
    log.logger.info("Finished all task!")

    user_stats_pdf = doris_recall_post_list_user_stats_pdf(spark, dt, user_col)
    append_recall_user_stats_to_metric_excel(metric_path, user_stats_pdf)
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
def save(input_path, to, cfg, dt, spark=None):
    cols = cfg.save.output_cols
    partition_col = cfg.save.partition_col
    df = spark.read.parquet(input_path).select(cols)
    pdf = df.toPandas()
    na_counts = pdf.isna().sum()
    log.logger.info(f"na counts: {na_counts}")
    log.logger.info(f"finish collect data! start insert into `{to}` ")
    conn, _ = hive_util.get_connection()
    data_loader._save_by_batch(pdf, to, cols, partition_col, dt, conn, batch_size=5000, logger=log.logger)
    conn.close()
    log.logger.info(f"save table succeed! insert {pdf.shape[0]} rows")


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


def test_load_data():

    tb = 'ai_muslim.ai_muslim_algo_rec_recall_post_list_txt'
    to_dt = '2025-07-01'

    spark = _init_spark()
    common_cfg = _read_config(read_common=True)
    props = doris_read_props(common_cfg)
    helper = DorisHelper(spark, props)

    db = 'muslim.ai_muslim'
    use_port=True
    query = """select * from ai_muslim.ai_muslim_algo_rec_recall_post_list where dt='2026-01-25' limit 10 """
    df = helper.doris_jdbc_read(query, is_table=False, database=db, use_port=use_port)
    df.printSchema()
    print("读取成功")

    df = df.drop(['dt'])


def load_and_save(iteration, dt):
    spark = _init_spark()
    cfg = _read_config(iteration)
    to = cfg.save.middle_target_table
    output_cols = cfg.save.output_cols
    partition_col = cfg.save.partition_col

    path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')
    path1 = osp.join(PathConfig.DATA_DIR, 'result', 'merged1')
    df = spark.read.parquet(path)
    df.write.mode('overwrite').option("compression", "zstd").parquet(path1)
    log.logger.info(f"save merge data at: {path1}")

    # def _load():
    #     sql = f"select * from ai_muslim.ai_muslim_algo_rec_recall_post_list where dt='{dt}' limit 100000 "
    #     # sql = f"select * from ai_muslim.ai_muslim_algo_rec_recall_post_list where dt='{dt}' "
    #     log.logger.info("start load data...")
    #
    #     doris_cfg = _read_config(read_common=True).doris
    #     db = doris_cfg.database
    #     helper = DorisHelper(spark, doris_cfg)
    #     input_df = helper.doris_jdbc_read(sql, is_table=False, database=db, use_port=True)
    #     return input_df
    #
    # df = _load()
    # log.logger.info(f"load data done!")

    common_cfg = _read_config(read_common=True)
    write_props = doris_write_props(common_cfg)
    helper = DorisHelper(spark, write_props)
    df = spark.read.parquet(path1)
    df = df.withColumn(partition_col, F.lit(dt))


    df1 = df.select(output_cols+[partition_col])
    # df1 = df1.fillna('', subset=df1.columns)

    helper.doris_write_stream_load(df1, dt, to)
    log.logger.info(f"save table succeed! insert {df1.count()} rows")


def test_doris():
    spark = _init_spark()
    common_cfg = _read_config(read_common=True)
    read_props = doris_read_props(common_cfg)
    write_props = doris_write_props(common_cfg)
    helper = DorisHelper(spark, read_props)

    db = 'muslim.ai_muslim'
    use_port=True
    query = """select * from ai_muslim.ai_muslim_algo_rec_recall_post_list where dt='2026-01-25' """
    df = helper.doris_jdbc_read(query, is_table=False, database=db, use_port=use_port)
    df.printSchema()
    print("读取成功")

    df = df.withColumn("dt", F.lit('2025-07-30'))
    df.show()
    print("数据集show")

    delete_sql = f"DELETE FROM ai_muslim.ai_muslim_algo_rec_recall_post_list WHERE dt = '2025-07-30' "
    helper_w = DorisHelper(spark, write_props)
    helper_w.doris_jdbc_write(df, 'ai_muslim.ai_muslim_algo_rec_recall_post_list', delete_sql=delete_sql, use_port=use_port)
    print("写入成功")


def restore_save(iteration, dt, metric_path):
    """最后一步保存至hive，恢复中间缓存数据"""

    cfg = _read_config(iteration)
    user_col = cfg.data.input_cols.user_col
    merged_path = osp.join(PathConfig.DATA_DIR, 'result', 'merged')

    log.logger.info("start write hive...")
    load_and_save(iteration, dt)
    log.logger.info("write hive done!")

    spark = _init_spark()
    user_stats_pdf = doris_recall_post_list_user_stats_pdf(spark, dt, user_col)
    append_recall_user_stats_to_metric_excel(metric_path, user_stats_pdf)
    if not osp.isdir(merged_path):
        log.logger.warning(f'merged parquet not found at {merged_path}')

    remove_persist()
    log.logger.info("Finished all task!")

    gen_alarm(metric_path, ['recall'], iteration=iteration)


if __name__ == '__main__':

    log.init_logger('spark')

    args = _parse_args()
    _log_args()

    try:
        if not args.restore:
            run(args.iteration, args.dt)
        else:
            restore_save(args.iteration, args.dt, args.metric_path)
    except Exception as e:
        log.logger.error(e)
        gen_alarm(None, ['recall'], iteration=args.iteration)

    # load_and_save('recall_als_2507', '2026-02-02')