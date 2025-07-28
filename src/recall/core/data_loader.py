# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 14:52
@Description: 
"""
import os.path
import random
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


# def _read_data_hive():
#     # todo:pyspark和hive版本不兼容问题
#     spark = _init_spark()
#
#     query = """ select * from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where dt='2025-07-16' limit 1 """
#
#     path = os.path.join(PathConfig.CONF_DIR, 'common.yaml')
#     from utils import common_util
#     cfg = common_util.read_yml_as_dict(path)['hive']
#     jdbc_url, user, password =cfg['jdbc_url'], cfg['username'], cfg['password']
#     df = spark.read \
#             .format('jdbc') \
#             .option("url", jdbc_url) \
#             .option("driver", "org.apache.hive.jdbc.HiveDriver") \
#             .option("query", query) \
#             .option("user", user) \
#             .option("password", password) \
#             .load()
#     # .option("dbtable", db_table) \
#     df.show()


def _read_data_hive(sql, partition_num = 64,spark=None):
    output_schema = "trace_id string, user_id bigint, post_id string, exposure_timestamp bigint, is_click int, click_timestamp bigint, is_praise int, is_comment int"
    partition_col = 'trace_id'
    res_df = hive_util.read_hive_distribute(sql, output_schema=output_schema, partition_col=partition_col, partition_num=partition_num, spark=spark)
    return res_df


def _read_data_hive_single(sql, spark=None):
    return hive_util.read_hive_single(sql, to_spark=True, spark=spark)


# @timing
# def _save(pdf, table, cols, partition_col, dt, engine, chunksize=1000):
#     pdf.to_sql(table, engine, if_exists='append', method='multi', index=False, chunksize=chunksize)


# @timing
# def _save(pdf, table, cols, partition_col, dt, conn):
#     import tempfile
#
#     # 步骤1: 创建临时CSV文件（不包含分区字段）
#     with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
#         # 只写入非分区字段
#         pdf.to_csv(f, index=False, header=False)
#         local_csv_path = 'file:' + f.name
#
#     cursor = conn.cursor()
#     try:
#         # 步骤3: 创建临时表（内部表）
#         temp_table = "temp_table_" + pd.Timestamp.now().strftime('%Y%m%d%H%M%S')
#
#         # 步骤4: 直接从本地加载数据到临时表
#         load_sql = f"""
#         LOAD DATA LOCAL INPATH '{local_csv_path}'
#         OVERWRITE INTO TABLE {table} PARTITION({partition_col}='{dt}')
#         """
#         cursor.execute(load_sql)
#
#         # 步骤5: 从临时表插入到分区表（动态分区）
#         cursor.execute("SET hive.exec.dynamic.partition=true")
#         cursor.execute("SET hive.exec.dynamic.partition.mode=nonstrict")
#
#         # insert_sql = f"""
#         # INSERT OVERWRITE TABLE {table} PARTITION({partition_col}='{dt}')
#         # SELECT * FROM {temp_table} t
#         # """
#         # cursor.execute(insert_sql)
#
#         conn.commit()
#         print(f"insert overwrite table `{table}` done!")
#
#     finally:
#         # 步骤6: 清理资源
#         cursor.execute(f"DROP TABLE IF EXISTS {temp_table}")
#         os.unlink(local_csv_path)  # 删除本地临时文件
#         cursor.close()
#         conn.close()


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

    # idx = 0
    # for record in data:
    #     cursor.execute(insert_sql, record)
    #     idx += 1
    #     if idx % 1000 == 0:
    #         print(f"write {idx} rows")
    # print(f"done! write total {idx} rows!")
    # conn.commit()
    # cursor.close()
    # return idx

# def _save_by_row(pdf, table, cols, partition_col, dt, conn):
#
#     data = pdf[cols].values.tolist()
#     tmpl = ', '.join( ['%s'] * len(cols) )
#     insert_sql = f"""
#     INSERT INTO {table} PARTITION ({partition_col}='{dt}')
#     VALUES ({tmpl})
#     """
#
#     # 批量插入
#     with conn.cursor() as cursor:
#         cursor.executemany(insert_sql, data)
#
#     conn.commit()

def _save_by_batch(pdf, table, cols, partition_col, dt, conn, batch_size=1000):

    cursor = conn.cursor()
    total = pdf.shape[0]
    offset = 0
    while offset <= total:
        end = min(offset + batch_size, total)
        data = pdf.iloc[offset:end][cols].values.tolist()
        values = ', '.join([str(tuple(i)) for i in data])
        insert_sql = f"""
        INSERT INTO {table} PARTITION ({partition_col}='{dt}')
        VALUES {values}
        """
        cursor.execute(insert_sql)
        conn.commit()
        offset += batch_size
        print(f"insert size: [{offset}/{total}]")
    print(f"insert done! total size: {total}")


if __name__ == '__main__':

    # _read_data_hive()

    spark = _init_spark()