# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/23 10:50
@Description: 
"""
import os.path
import math
from pyhive import hive
import pandas as pd

from conf.system import PathConfig
from utils import common_util
from utils.time_util import timing


def get_connection(path=None):
    if not path:
        path = os.path.join(PathConfig.CONF_DIR, 'common.yaml')
    hive_props = common_util.read_yml_as_dict(path).hive

    hive_props1 = parse(hive_props)
    configuration = hive_props.configuration
    conn = hive.Connection(**hive_props1, configuration=configuration)
    return conn, hive_props1


def get_fieldnames(conn, table):
    """
    返回字段名列表
    :param conn:
    :param table:
    :return:
    """
    cursor = conn.cursor()
    cursor.execute(f"DESCRIBE {table}")
    columns = cursor.fetchall()
    return [col[0] for col in columns if col[0].strip()]


def parse(hive_props):
    props = {}
    jdbc_url = hive_props.get('jdbc_url')
    host, port = jdbc_url.split('//', maxsplit=1)[1].rsplit('/', maxsplit=1)[0].split(':')
    props.update({'host': host,
                'port': port,
                'username': hive_props.get('username'),
                'password': hive_props.get('password'),
                'auth': 'LDAP',
                })
    return props


def get_total_count(sql, conn):
    try:
        cursor = conn.cursor()
        query = f"""select count(1) c from ({sql}) tmp """
        cursor.execute(query)
        return cursor.fetchone()[0]
    except Exception as ex:
        print("query failed!")


def query_hive_slice(slice_info, sql, cols, orderby, hive_props):
    """
    查询特定行范围的切片
    slice_info包含：slice_id, start_row, end_row
    """
    from pyhive.exc import Error
    conn = None
    results = []

    selected = ','.join(cols)
    for _, row in slice_info.iterrows():
        start = int(row['start_row'])
        count = int(row['end_row'] - row['start_row'])
        query = f"""
        SELECT {selected} FROM (
            SELECT {selected}, ROW_NUMBER() OVER (ORDER BY {orderby}) as rn 
            FROM ({sql}) tmp
        ) t 
        WHERE rn BETWEEN {start} AND {start + count - 1}
        """

        try:
            conn = hive.Connection(**hive_props)
            # df = pd.read_sql(query, conn)
            df = read_hive_single(sql, conn=conn, to_pandas=True)
            results.append(df)
        except Error as e:
            print(f"Error querying slice {row['slice_id']}: {str(e)}")
        finally:
            if conn:
                conn.close()

    return pd.concat(results) if results else pd.DataFrame()


@timing
def read_hive_single(sql, conn=None, to_spark=False, spark=None, to_pandas=False, schema=None, logger=None):
    if not conn:
        conn, hive_props1 = get_connection()
    logger.info("hive connected!")
    cursor = conn.cursor()
    cursor.execute(sql)
    headers = [desc[0] for desc in cursor.description]
    results = []
    idx = 0
    while True:
        row = cursor.fetchone()
        if row is None:  # 没有更多数据
            break
        results.append(row)
        idx += 1
        if idx % 10000 == 0:
            logger.info(f'fetched {idx} rows')
    logger.info(f'fetched done, total {idx} rows')
    cursor.close()
    if to_spark:
        if spark is None:
            raise Exception('no spark session')
        _schema = schema if schema else headers
        df = spark.sparkContext.parallelize(results).toDF(schema=_schema)
        return df
    if to_pandas:
        return pd.DataFrame(results, columns=headers)
    return results, headers


def read_hive_distribute(sql, output_schema, partition_col, partition_num=16, spark=None):

    conn, hive_props1 = get_connection()
    total_count = get_total_count(sql, conn)  # 示例值：1000000
    partition_size = math.ceil(total_count / partition_num)  # 每个分片行数
    print(f"total count: {total_count}")

    slices = []
    for i in range(partition_num):
        start = i * partition_size
        end = min((i + 1) * partition_size, total_count)
        slices.append((i, start, end))

    slice_df = spark.createDataFrame(slices, ["slice_id", "start_row", "end_row"])

    # pdf1 = pd.DataFrame(slices, columns=['slice_id', 'start_row', 'end_row']).iloc[:1]
    # pdf1.iloc[0]['end_row'] = 2

    cols = [i.split()[0].strip() for i in output_schema.split(',')]
    # 分布式执行查询（每个分片一个task）
    func = lambda slice_info: query_hive_slice(slice_info, sql, cols=cols, orderby=partition_col, hive_props=hive_props1)
    result_df = slice_df.groupby("slice_id").applyInPandas(
        func,
        schema=output_schema
    )
    return result_df


if __name__ == '__main__':

    # from spark_util import _init_spark
    # spark = _init_spark()
    #
    # # 必须是一个sql表达式，不支持单独的表
    # sql = "select trace_id, is_click from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where dt='2025-07-16' and is_click=1 "
    # output_schema = "trace_id string,is_click int"
    # partition_col = 'trace_id'
    # partition_num = 8
    #
    # result_df = read_hive_distribute(sql, output_schema, partition_col, partition_num, spark)
    # print(f"Total rows fetched: {result_df.count()}")


    # sql = """
    #         SELECT trace_id,user_id,post_id,exposure_timestamp,is_click,click_timestamp,is_praise,is_comment FROM (
    #         SELECT trace_id,user_id,post_id,exposure_timestamp,is_click,click_timestamp,is_praise,is_comment, ROW_NUMBER() OVER (ORDER BY trace_id) as rn
    #         FROM (select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '2025-07-20' and '2025-07-20') and is_click=1 ) tmp
    #     ) t
    #     WHERE rn BETWEEN 384840 AND 394460
    # """
    # path = os.path.join(PathConfig.CONF_DIR, 'common.yaml')
    # hive_props = common_util.read_yml_as_dict(path)['hive']
    #
    # hive_props1 = parse(hive_props)
    # conn = hive.Connection(**hive_props1)
    # cs = conn.cursor()
    # cs.execute(sql)
    # conn.commit()
    # conn.close()

    sql = """
        select trace_id, user_id, post_id, exposure_timestamp, is_click, click_timestamp, is_praise, is_comment from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr where (dt between '2025-07-20' and '2025-07-20') and is_click=1 limit 10
    """
    results, headers = read_hive_single(sql)
    pdf = pd.DataFrame(results, columns=headers)

    from spark_util import _init_spark
    spark = _init_spark()
    df = spark.createDataFrame(results, schema=headers)
    df.show()


