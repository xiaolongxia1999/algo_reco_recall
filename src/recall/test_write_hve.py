# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/12/26 14:14
@Description: 
"""

import os.path as osp
from conf.system import PathConfig
from lib import log
from utils import common_util
import time
from py4j.java_gateway import java_import


def write_hive_by_jdbc(df, table, props, partition_expr=None):
    # 创建JDBC连接
    spark = df.sparkSession
    java_import(spark._jvm, "java.sql.DriverManager")

    # 加载Hive JDBC驱动
    spark._jvm.Class.forName( props['driver'])
    jdbc_url = props['jdbc_url']

    temp_view_name = "temp_data_" + str(int(time.time() * 1000))
    df.createOrReplaceTempView(temp_view_name)
    print(f"创建临时视图: {temp_view_name}")
    # 建立连接
    conn = spark._jvm.DriverManager.getConnection(
        jdbc_url,
        props["username"],
        props["password"]
    )
    stmt = conn.createStatement()

    # 构建Hive SQL
    # 使用INSERT OVERWRITE覆盖指定分区
    partition_expr = f'PARTITION({partition_expr})' if partition_expr else ''

    sql = f"""
        INSERT OVERWRITE TABLE {table}
        {partition_expr}
        SELECT * FROM {temp_view_name}
    """
    print(f"执行Hive SQL: {sql}")

    # 执行SQL
    stmt.execute(sql)
    print(f"数据成功写入Hive分区 {partition_expr}")

    # 5. 清理临时视图
    spark.catalog.dropTempView(temp_view_name)
    print(f"已清理临时视图: {temp_view_name}")
    
def main():
    from spark_util import _init_spark
    spark = _init_spark()
    def gen_df():
        

    df =
    to = 'ai_muslim.ai_muslim_algo_rec_recall_post_list'
    dt = '2025-08-01'
    cf_path = osp.join(PathConfig.CONF_DIR, 'biz_conf', 'common.yaml')
    props = common_util.read_yml_as_dict(cf_path).hive
    write_hive_by_jdbc(df, table=to, props=props, partition_expr=f"dt='{dt}'")
    print(f"save table succeed! insert {df.count()} rows")
