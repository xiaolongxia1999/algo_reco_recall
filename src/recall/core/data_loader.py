# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 14:52
@Description: 
"""
import os.path
import random
import traceback

import pandas as pd
import pyhive.hive

from pyspark.sql import functions as F

from conf.system import PathConfig
from spark_util import _init_spark
from utils import hive_util
from utils.time_util import timing


def _read_data_test(cols=[], spark=None, scale=False):
    # path = '/Users/yalla/PycharmProjects/muslim_reco_recall/tmp/contrib/data/ummah曝光表.xlsx'
    path = '/Users/yalla/PycharmProjects/muslim_reco_recall/tmp/contrib/data/ummah推荐日志表.xlsx'
    # path = '/home/ec2-user/chengliang/muslim_reco_recall/data/ummah推荐日志表.xlsx'
    pdf = pd.read_excel(path).iloc[:500]
    headers = pdf.columns.tolist()
    sc = spark.sparkContext
    df = sc.parallelize(pdf.values.tolist()).toDF(headers)
    if cols:
        df = df.select(*cols)
    if scale:
        replicas = 3
        scale_times = replicas * len(pdf)
        # pdf1 = pd.concat([pdf]*replicas, axis=0)
        # df1 = sc.parallelize(pdf1.values.tolist()).toDF(headers).select('user_id', 'i')
        df1 = sc.parallelize([[1]] * scale_times).toDF(['num'])

        df = df.crossJoin(df1).drop(df1['num'])
        print(f"scale times: {scale_times}")
        df = df.withColumn('user_id', F.col('user_id').cast('string')).withColumn('user_id', F.col('post_id').cast('string'))

        @F.udf(returnType='string')
        def modify(c):
            return c + str(random.randint(0, scale_times))
        @F.udf(returnType='long')
        def add_time(c):
            return c + random.randint(0, 100000)
        for c in ['user_id', 'post_id']:
            df = df.withColumn(c, modify(c))
        df = df.withColumn('click_timestamp', add_time('click_timestamp'))

        save_path = os.path.join(PathConfig.DATA_DIR, 'temp_data')
        df.repartition(32).write.mode('overwrite').parquet(save_path)

        df = spark.read.parquet(save_path)
        scnt = df.count()
        ucnt = df.select('user_id').distinct().count()
        icnt = df.select('post_id').distinct().count()
        print(f"temp data, sample cnt {scnt}, user cnt {ucnt}, item cnt {icnt}, save path: {save_path}")

    return df


def _read_data_gen(user_num, item_num, rating_num, spark=None):
    sc = spark.sparkContext
    user_ids = list(range(user_num))
    items_ids = list(range(item_num))

    ratings = [(random.choice(user_ids), random.choice(items_ids), 1) for i in range(int(rating_num))]
    ratings_df = sc.parallelize(ratings).toDF(['user_id', 'post_id', 'is_click'])
    for i in ['user_id', 'post_id']:
        ratings_df = ratings_df.withColumn(i, F.col(i).cast('string'))
    return ratings_df


def _read_data_hive(sql, partition_num = 64,spark=None):
    output_schema = "trace_id string, user_id bigint, post_id string, exposure_timestamp bigint, is_click int, click_timestamp bigint, is_praise int, is_comment int"
    partition_col = 'trace_id'
    res_df = hive_util.read_hive_distribute(sql, output_schema=output_schema, partition_col=partition_col, partition_num=partition_num, spark=spark)
    return res_df


def _read_data_hive_single(sql, spark=None, conn=None, schema=None, logger=None):
    return hive_util.read_hive_single(sql, conn=conn, to_spark=True, spark=spark, schema=schema, logger=logger)


@timing
def _save_by_row(pdf, table, cols, partition_col, dt, conn):
    import traceback
    cursor = conn.cursor()
    cols = [i for i in cols if i != partition_col]
    # del_sql = f" delete from {table} where dt = '{dt}' "
    # cursor.execute(del_sql)

    data = pdf[cols].values.tolist()
    tmpl = ', '.join( ['%s'] * len(cols) )
    insert_sql = f"""
    INSERT INTO {table} PARTITION ({partition_col}='{dt}')
    VALUES ({tmpl})
    """
    print('insert template' + insert_sql)
    try:
        cursor.executemany(insert_sql, data)
    except:
        conn.rollback()
        traceback.print_exc()
    finally:
        cursor.close()


def _save_by_batch(pdf, table, cols, partition_col, dt, conn, batch_size=1000, logger=None):

    cursor = conn.cursor()
    total = pdf.shape[0]
    offset = 0

    @timing
    def _insert_batch(data):

        try:
            hive_conf = """
            set hive.exec.reducers.bytes.per.reducer=134217728;
            set hive.merge.mapfiles=true;
            set hive.merge.mapredfiles=true;
            set hive.merge.size.per.task=134217728;
            """
            for cf in hive_conf.splitlines():
                cf1 = cf.strip(';').strip()
                if cf1:
                    cursor.execute(cf1)
                    logger.info(f"succeed: {cf1}")
            conn.commit()
            logger.info("set hive succeed!")
        except:
            logger.error("set hive failed!")

        values = ', '.join([str(tuple(i)) for i in data])
        insert_sql = f"""
        INSERT INTO {table} PARTITION ({partition_col}='{dt}')
        VALUES {values}
        """
        cursor.execute(insert_sql)
        conn.commit()

    while offset <= total:
        end = min(offset + batch_size, total)
        batch = pdf.iloc[offset:end][cols].values.tolist()
        _insert_batch(batch)
        offset += batch_size
        logger.info(f"insert size: [{offset}/{total}]")
    logger.info(f"insert done! total size: {total}")


def _save_by_batch_multi_days(pdf, table, cols, partition_col, dt_list, conn, batch_size=1000, logger=None):
    """插入多天结果"""
    cursor = conn.cursor()
    offset = 0

    @timing
    def _insert_batch(data, dt):

        try:
            hive_conf = """
            set hive.exec.reducers.bytes.per.reducer=134217728;
            set hive.merge.mapfiles=true;
            set hive.merge.mapredfiles=true;
            set hive.merge.size.per.task=134217728;
            """
            for cf in hive_conf.splitlines():
                cf1 = cf.strip(';').strip()
                if cf1:
                    cursor.execute(cf1)
                    logger.info(f"succeed: {cf1}")
            conn.commit()
            logger.info("set hive succeed!")
        except:
            logger.error("set hive failed!")

        values = ', '.join([str(tuple(i)) for i in data])
        insert_sql = f"""
        INSERT INTO {table} PARTITION ({partition_col}='{dt}')
        VALUES {values}
        """
        cursor.execute(insert_sql)
        conn.commit()

    for dt in dt_list:
        pdf1 = pdf[pdf['dt']==dt]
        total = pdf1.shape[0]
        while offset <= total:
            end = min(offset + batch_size, total)
            batch = pdf1.iloc[offset:end][cols].values.tolist()
            _insert_batch(batch, dt)
            offset += batch_size
            logger.info(f"insert size: [{offset}/{total}]")
        logger.info(f"insert done! date: {dt}, total size: {total}")


if __name__ == '__main__':

    # _read_data_hive()

    spark = _init_spark()