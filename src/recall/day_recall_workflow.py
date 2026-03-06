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
from pyspark.sql import functions as F, SparkSession

from spark_util import _init_spark
from recall.core.als import get_user_item_embedding, action_score_aggregate
from recall.core.ann_search import distribute_ann_search_faiss
from recall.route.ucf import ucf
from recall.route.icf import icf
from recall.core.word2vec import node2vec_graph
from conf.system import PathConfig
from recall.core import data_loader
from recall.core import metric
from utils import hive_util
from utils import date_util
from utils.spark_util import DorisHelper
from utils.time_util import timing
from lib import log
from utils.common_util import decompress_from_gzip_base64
from utils.alarm_util import gen_alarm
from utils import common_util


# def _parse_args():
#     """解析输入参数"""
#     parser = argparse.ArgumentParser()
#     parser.add_argument('--iteration',type=str, required=True, help='迭代版本，示例: recall_als_2507')
#     parser.add_argument('--dt', type=str, required=True, help='任务执行日期')
#     parser.add_argument('--reload_datasource', action='store_true', help='是否重载数据')
#     parser.add_argument('--restore', action='store_true', help='恢复最后一步:写入数据,必须制定metric path')
#     parser.add_argument('--metric_path', type=str, required=False, help='各召回评估指标路径')
#
#     args = parser.parse_args()
#     return args

def _parse_args():
    """解析输入参数"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration',type=str, required=False, help='迭代版本，示例: recall_als_2507')
    parser.add_argument('--dt', type=str, required=False, help='任务执行日期')
    parser.add_argument('--reload_datasource', action='store_true', help='是否重载数据')
    parser.add_argument('--restore', action='store_true', help='恢复最后一步:写入数据,必须制定metric path')
    parser.add_argument('--metric_path', type=str, required=False, help='各召回评估指标路径')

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
    save_path = osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'merged')
    df_recall.write.mode('overwrite').parquet(save_path)
    return save_path


def _read_config(iteration=None, read_common=False):
    if iteration:
        cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', iteration, 'train.yaml')
    elif read_common:
        cf_path = osp.join(PathConfig.CONF_DIR, 'common.yaml')
    else:
        raise Exception('empty iteration and read_common value')
    config = common_util.read_yml_as_dict(cf_path)
    return config


def get_user_history(df, user_col, item_col, rating_col, time_col):
    df = df.fillna(0, subset=[time_col])

    from pyspark.sql import Window
    window = Window.partitionBy(user_col).orderBy(F.col(time_col).desc())
    # collect_list不保证原排序,需要先用window函数指定顺序,再聚合
    df = df.withColumn('rank', F.row_number().over(window))

    handle_cols = [user_col, item_col, rating_col, time_col]

    df_user_hist = df.withColumn("bundle", F.struct("rank", *handle_cols)) \
        .groupBy(user_col) \
        .agg(F.array_sort(F.collect_list("bundle")).alias("sorted_bundles")) \
        .select(
            user_col,
            F.col(f"sorted_bundles.{item_col}").alias(item_col),
            F.col(f"sorted_bundles.{time_col}").alias(time_col),
            F.col(f"sorted_bundles.{rating_col}").alias(rating_col)
    )


    # def collect_sorted_items(pdf):
    #     key = pdf.iloc[0][user_col]
    #     pdf.sort_values(by="rank", ascending=True, inplace=True)
    #     items = pdf[item_col].tolist()
    #     ratings = pdf[rating_col].tolist()
    #     time_list = pdf[time_col].tolist()
    #     values = [[key, items, ratings, time_list]]
    #     return pd.DataFrame(values, columns=handle_cols)
    #
    # schema = {}
    # for field in df.schema:
    #     name = field.name
    #     if name in handle_cols:
    #         dtype = field.dataType.simpleString()
    #         if name == user_col:
    #             type_str = f'{name} {dtype}'
    #         else:
    #             type_str = f'{name} array<{dtype}>'
    #         schema[name] = type_str
    # schema1 = [schema[i] for i in handle_cols]
    # output_schema = ','.join(schema1)
    # df_user_hist = df.groupBy(user_col).applyInPandas(collect_sorted_items, schema=output_schema)

    df_user_hist = df_user_hist.withColumnRenamed(item_col, 'item_list')
    return df_user_hist


def remove_persist():
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'similar_candidate'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'vectors'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'merged'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'merged1'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'ucf', 'ucf'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'icf', 'icf'))
    shutil.rmtree(osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'icf', 'node2vec'))
    log.logger.info('remove directory done!')


def is_dir_large_enough(dir_path, min_size_mb=1):
    """判断目录存储大小是否>1mb"""
    from pathlib import Path
    path = Path(dir_path)
    if not path.exists() or not path.is_dir():
        return False
    total_size = sum(f.stat().st_size for f in path.rglob('*') if f.is_file())
    min_size_bytes = min_size_mb * 1024 * 1024
    return total_size >= min_size_bytes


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
    alpha = als_cfg.alpha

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

    seed = cfg.seed

    # 预定义列,中间数据流转用
    rating_col ='rating'

    spark = _init_spark()
    output_cols = cfg.save.output_cols

    start = date_util.date_minus(dt, days, fmt='%Y-%m-%d')
    end = date_util.date_minus(dt, 1, fmt='%Y-%m-%d')   # 执行任务日期的前一天
    dt_range = {'start': start, 'end': end}
    log.logger.info(f"sample source date range: start {start}, end {end}")

    def _prepare():
        data_path = os.path.join(PathConfig.DATA_DIR, biz_name)
        os.makedirs(data_path, exist_ok=True)
    _prepare()

    # def load_data():
    #     path = os.path.join(PathConfig.SQL_DIR, f'{data_cfg.sql_file}.sql')
    #     with open(path, 'r') as f:
    #         sql = f.read()
    #         for i in ['start', 'end']:
    #             v = dt_range[i]
    #             sql = sql.replace('{{'+i+'}}', v)
    #         f.close()
    #     log.logger.info("start load data...")

    #     doris_cfg = _read_config(read_common=True).doris
    #     db = doris_cfg.database
    #     helper = DorisHelper(spark, doris_cfg)
    #     input_df = helper.doris_jdbc_read(sql, is_table=False, database=db, use_port=True)
    #     if filter_expr:
    #         input_df = input_df.where(filter_expr)
    #     log.logger.info(f"input data count: {input_df.count()}")
    #     return input_df

    def load_data():
        path = '/Users/yalla/PycharmProjects/algo_reco_recall/data/okey/test_data.xlsx'
        pdf = pd.read_excel(path).drop(columns=['dt'])
        cols = pdf.columns.tolist()
        df = spark.sparkContext.parallelize(pdf.values.tolist()).toDF(cols)
        return df
    
    input_df = load_data()
    log.logger.info("load data done!")

    # def load_and_reload():
    #     """搜参用"""
    #     save_path = os.path.join(PathConfig.DATA_DIR, biz_name, 'datasource', f'{start}_{end}')
    #     os.makedirs(save_path, exist_ok=True)

    #     has_files = is_dir_large_enough(save_path, min_size_mb=1)

    #     if not has_files:
    #         print("目录为空或不存在, 从数据库读取")
    #         input_df = load_data()
    #         input_df.write.mode('overwrite').option("compression", "zstd").parquet(save_path)

    #     input_df = spark.read.parquet(save_path)
    #     log.logger.info(f"input data count: {input_df.count()}")
    #     return input_df

    # input_df = load_and_reload()
    # log.logger.info("load and reload data done!")

    # 行为分聚合.按user、item、session聚合：对某个user，每个session下，item各行为按权重求和
    df_scores = action_score_aggregate(input_df, weights, output_col=rating_col)
    # 评分矩阵构建，将同一item不同session的得分求和.也即行为次数越多,得分越高
    df_ratings = df_scores.groupby([user_col, item_col]).agg(F.sum(rating_col).alias(rating_col))
    log.logger.info("build rating matrix done!")

    u_emb_path, i_emb_path = get_user_item_embedding(df_ratings, user_col, item_col, rank=rank, max_iter=max_iter, reg_param=reg_param,
                            test_ratio=test_ratio, rating_col=rating_col, cold_start_strategy=cold_start_strategy,biz_name=biz_name, alpha=alpha, seed=seed)
    log.logger.info(f"train als done!")

    #
    df_behavior = get_user_history(df_scores, user_col, item_col, rating_col, time_col=ts_col)
    log.logger.info("get user behavior history done!")

    # todo:确认是否需要按item去重, n2v训练采用标准node2vec算法（图+有偏随机游走+Skip-Gram）
    i_emb_n2v_path = node2vec_graph(df_behavior, col='item_list', n2v_params=n2v_params, output_cols=[item_col, 'features'], biz_name=biz_name, seed=seed)
    log.logger.info(f"train node2vec done!")

    # 3 路 embedding 降维可视化（ucf/icf/node2vec 各一张图，以 iteration 命名区分版本）
    from recall.core.embedding_viz import visualize_embeddings
    sil_scores = {}
    for name, path, id_c in [('ucf', u_emb_path, user_col), ('icf', i_emb_path, item_col), ('node2vec', i_emb_n2v_path, item_col)]:
        try:
            out = visualize_embeddings(path, id_col=id_c, feature_col='features', biz_name=biz_name, iteration=iteration, output_name=name, seed=seed)
            if out is not None:
                out_path, sil_score = out
                sil_scores[name] = sil_score
                log.logger.info(f"embedding viz [{name}] saved: {out_path}, 轮廓系数: {sil_score:.4f}")
        except Exception as e:
            log.logger.warning(f"embedding viz [{name}] failed: {e}")
    _fmt = lambda x: f"{x:.4f}" if isinstance(x, (int, float)) else "N/A"
    log.logger.info(f"3路 embedding 轮廓系数: ucf={_fmt(sil_scores.get('ucf'))}, icf={_fmt(sil_scores.get('icf'))}, node2vec={_fmt(sil_scores.get('node2vec'))}")

    u_similar_path = distribute_ann_search_faiss(u_emb_path, top_n=ucf_topn, id_col=user_col, recall_partition=ucf_route, feature_col='features', spark=spark, biz_name=biz_name)
    i_similar_path = distribute_ann_search_faiss(i_emb_path, top_n=icf_topn, id_col=item_col, recall_partition=icf_route, feature_col='features', spark=spark, biz_name=biz_name)
    i_similar_n2v_path = distribute_ann_search_faiss(i_emb_n2v_path, top_n=n2v_topn, id_col=item_col, recall_partition=n2v_route, feature_col='features', spark=spark, biz_name=biz_name)
    log.logger.info(f"ann search done!")


    ucf_save_path = ucf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=ucf_cfg.limit, ann_search_path=u_similar_path,
                        recall_partition=ucf_route, biz_name=biz_name)
    log.logger.info(f"ucf recall done!")

    icf_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=icf_cfg.limit, ann_search_path=i_similar_path,
                        recall_partition=icf_route, recent_n=icf_recent_n, biz_name=biz_name)
    log.logger.info(f"icf recall done!")

    # n2v召回: n2v的item embedding + icf召回方式
    n2v_save_path = icf(df_behavior, dt, id_col=user_col, behave_col='item_list', rating_col=rating_col, time_col=ts_col,
                        item_id_col=item_col, output_col='post_list', limit=n2v_cfg.limit, ann_search_path=i_similar_n2v_path,
                        recall_partition=n2v_route, recent_n=n2v_recent_n, biz_name=biz_name)
    log.logger.info(f"node2vec recall done!")

    df_recall_result_paths = [ucf_save_path, icf_save_path, n2v_save_path]
    save_path = merge_recall_routes(df_recall_result_paths, output_cols, spark)
    log.logger.info(f"merge recall routes done!")

    log.logger.info('start evaluate...')
    metric_path = evaluate(df_behavior, user_col, df_recall_result_paths, iteration)
    log.logger.info('evaluate done!')

    # # todo:保存、alarm，后续放开注释
    # log.logger.info("start write hive...")
    # load_and_save(iteration, dt)
    # log.logger.info("write hive done!")
    remove_persist()
    # log.logger.info("Finished all task!")
    #
    # gen_alarm(metric_path, ['recall'])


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
    os.makedirs(osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'metric'), exist_ok=True)
    current_time = date_util.current_time()
    path = osp.join(PathConfig.DATA_DIR, biz_name, 'middle', 'metric', f'{current_time}.{iteration}.xlsx')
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


def load_and_save(iteration, dt):
    spark = _init_spark()
    cfg = _read_config(iteration)
    to = cfg.save.middle_target_table
    output_cols = cfg.save.output_cols
    partition_col = cfg.save.partition_col

    path = osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'merged')
    path1 = osp.join(PathConfig.DATA_DIR, biz_name, 'result', 'merged1')
    df = spark.read.parquet(path)
    df.write.mode('overwrite').option("compression", "zstd").parquet(path1)
    log.logger.info(f"save merge data at: {path1}")
    doris_cfg = _read_config(read_common=True).doris
    helper = DorisHelper(spark, doris_cfg)
    df = df.withColumn(partition_col, F.lit(dt))


    df1 = df.select(output_cols+[partition_col])
    # df1 = df1.fillna('', subset=df1.columns)

    helper.doris_write_stream_load(df1, dt, to)
    log.logger.info(f"save table succeed! insert {df1.count()} rows")


def restore_save(iteration, dt, metric_path):
    """最后一步保存至hive，恢复中间缓存数据"""

    log.logger.info("start write hive...")
    load_and_save(iteration, dt)
    log.logger.info("write hive done!")
    remove_persist()
    log.logger.info("Finished all task!")

    gen_alarm(metric_path, ['recall'])


if __name__ == '__main__':

    log.init_logger('spark')
    biz_name = 'okey'

    args = _parse_args()
    _log_args()

    # try:
    #     if not args.restore:
    #         run(args.iteration, args.dt)
    #     else:
    #         restore_save(args.iteration, args.dt, args.metric_path)
    # except Exception as e:
    #     log.logger.error(e)
    #     gen_alarm(None, ['recall'])

    os.environ['OBJC_DISABLE_INITIALIZE_FORK_SAFETY'] = 'YES'
    spark = SparkSession.builder.master('local[*]').getOrCreate()
    run('recall_als_2603_base_als', '2026-03-01')