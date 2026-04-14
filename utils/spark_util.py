# -*- coding: utf-8 -*-
# ===============================================================
#
#    @Create Author : chengliang
#    @Time          : 2025/6/13 09:45
#    @Description   : spark任务常用功能
#
# ===============================================================

import time
import pymysql
from py4j.java_gateway import java_import

from conf.system import PathConfig

# doris 配置里给 Spark JDBC 用的项，不可传给 pymysql.connect
_DORIS_PYMYSQL_SKIP_KEYS = frozenset(
    {
        "driver",
        "jdbc_fetch_size",
        "jdbc_query_timeout",
        "jdbc_socket_timeout_ms",
        "jdbc_connect_timeout_ms",
    }
)


class ExecuteType:

    READ = 'read'
    WRITE = 'write'
    EXECUTE = 'execute'


class DorisHelper:

    def __init__(self, spark, props, fetchsize=None, timeout=None):
        self.spark = spark
        self.props = props
        self.driver_name = props['driver']
        # 大查询（如多日行为明细 JDBC 落盘）默认 300s 易触发 Doris「Unknown thread id」；可用 props 或入参覆盖
        self.fetchsize = int(fetchsize if fetchsize is not None else props.get('jdbc_fetch_size', 1000))
        self.timeout = int(timeout if timeout is not None else props.get('jdbc_query_timeout', 300))

    def connect_doris(self, db=None):
        import pymysql

        if not db:
            db = self.props['database']
        conn = pymysql.connect(
            host=self.props['host'],  # Doris FE 的 IP 地址
            port=self.props['port'],  # Doris 查询端口 (默认为 9030)
            user=self.props['user'],  # 你的用户名
            password=self.props['password'],
            database=db  # 可选：默认进入的库名
        )
        return conn

    def execute(self, query):
        conn = self.connect_doris()
        try:
            with conn.cursor() as cursor:
                cursor.execute(query)  # 建议使用参数化查询防止 SQL 注入
                conn.commit()
                print("doris execute success")
        finally:
            # 5. 关闭连接
            conn.close()

    def get_jdbc_url_and_props(self, database=None, use_port=True):
        host = self.props['host']
        port = self.props['port']
        if not database:
            database = self.props['database']
        user = self.props['user']
        password = self.props['password']
        if use_port:
            jdbc_url = f"jdbc:mysql://{host}:{port}/{database}?useSSL=false"
        else:
            jdbc_url = f"jdbc:mysql://{host}/{database}?useSSL=false"
        # 长时间 JDBC 拉取（Spark 读 Doris）时，若 URL 未显式设置 socketTimeout，中间件/驱动易在约 30～60s
        # 空闲后出现 Communications link failure / EOF；默认给足时长并打开 tcpKeepAlive。
        sock_ms = self.props.get("jdbc_socket_timeout_ms")
        if sock_ms is None:
            sock_ms = 7_200_000
        else:
            sock_ms = int(sock_ms)
        conn_ms = self.props.get("jdbc_connect_timeout_ms")
        if conn_ms is None:
            conn_ms = 60_000
        else:
            conn_ms = int(conn_ms)
        jdbc_url += (
            f"&connectTimeout={conn_ms}"
            f"&socketTimeout={sock_ms}"
            f"&tcpKeepAlive=true"
        )
        properties = {
            "user": user,
            "password": password,
            "driver": self.driver_name,  # mysql5.x
            # "driver": "com.mysql.cj.jdbc.Driver", # mysql8.x+使用
            # 性能优化参数
            "fetchsize": f"{self.fetchsize}",
            "queryTimeout": f"{self.timeout}",
        }
        return jdbc_url, properties

    def doris_jdbc_read(self, query, is_table=False, database=None, use_port=True):
        """
        spark通过jdbc读取starrocks
        :param spark(SparkSession):
        :param query(str): 表达式，支持表、复杂查询
        :param config(addict.Addict): 配置
        :param is_table(bool):  是否表,当query是复杂查询时,需要为False
        :param fetchsize: 每次获取的行数
        :param timeout: 查询超时时间
        :param kind: 类型: read, write, execute
        :param partition_expr: 插入分区表达式,例如: dt='2025-12-24'
        :return: SparkSession.DataFrame
        """
        jdbc_url, properties = self.get_jdbc_url_and_props(database=database, use_port=use_port)
        print(f"jdbc url: {jdbc_url}")
        print(f"properties: {properties}")
        query = query if is_table else f"({query}) as temp"
        df = self.spark.read.jdbc(url=jdbc_url, table=query, properties=properties)
        return df

    def get_connection_from_spark(self):
        jdbc_url, properties = self.get_jdbc_url_and_props()
        # 获取 JVM 引用
        gw = self.spark._sc._gateway
        # 加载 MySQL 驱动类
        gw.jvm.Class.forName('com.mysql.jdbc.Driver')
        user = properties['user']
        password = properties['password']
        # 获取连接
        conn = gw.jvm.java.sql.DriverManager.getConnection(jdbc_url, user, password)
        return conn

    def execute_doris_sql(self, sql):
        connection = None
        props = {
            k: v
            for k, v in dict(self.props).items()
            if k not in _DORIS_PYMYSQL_SKIP_KEYS
        }

        try:
            connection = pymysql.connect(**props)
            with connection.cursor() as cursor:
                print(f"正在执行 SQL: {sql}")
                # todo: 报错:出现错误: (1105, 'errCode = 2, detailMessage = delete command could be only used on olap table')
                affected_rows = cursor.execute(sql)
                connection.commit()
                print(f"执行成功！受影响行数: {affected_rows}")
        except Exception as e:
            print(f"出现错误: {e}")
            if connection:
                connection.rollback()
        finally:
            # 4. 关闭连接
            if connection:
                connection.close()

    def doris_write_stream_load(self, df, dt, save_table, middle_tb=None):
        import os
        import polars as pl
        import shutil
        from utils.doris_util import run
        save_path = os.path.join(PathConfig.TMP_DIR, 'save_res.csv')
        temp_parquet_dir = os.path.join(PathConfig.TMP_DIR, 'save_polars')

        df.write.mode("overwrite").parquet(temp_parquet_dir)

        # 3. Polars 读取整个目录
        # Polars 能够并行扫描所有生成的 .parquet 文件，效率极高
        pl_df = pl.read_parquet(f"{temp_parquet_dir}/*.parquet")
        pl_df.write_csv(save_path, separator=",", include_header=False,
                        line_terminator="\n",  # 确保使用 \n 换行
                        # quote_char='"',  # 使用双引号包裹字段
                        # # 处理特殊值
                        # null_value="",  # NULL 值处理
                        # # 日期时间格式
                        # date_format="%Y-%m-%d",
                        # datetime_format="%Y-%m-%d %H:%M:%S",
                        # time_format="%H:%M:%S",
                        # # 其他配置
                        # float_precision=6,  # 浮点数精度
                        # include_bom=False,  # 不要 BOM
                        )
        row_n = int(pl_df.shape[0])
        print(f"plf save size: {row_n}")

        if not middle_tb:
            middle_tb = 'tmp_ai.ai_muslim_algo_rec_recall_post_list_v1'
        run(dt, middle_tb, save_table, save_path, self.props)

        if os.path.exists(save_path):
            os.remove(save_path)
        if os.path.exists(temp_parquet_dir):
            shutil.rmtree(temp_parquet_dir)
        return row_n

    def doris_jdbc_write(self, df, save_table, delete_sql=None, use_port=True, partition_num=200, batchsize=5000, format='doris'):
        """
        写入doris:
            1.先删除某个分区
            2.再追加到表中
        :param df(pyspark.DataFrame): 数据
        :param delete_sql(str): 删除某个分区表
        :return:
        """
        jdbc_url, properties = self.get_jdbc_url_and_props(use_port=use_port)
        if delete_sql:
            self.execute_doris_sql(delete_sql)
            print(f"删除当天数据成功: {delete_sql}")
        user, pwd, driver = properties['user'], properties['password'], properties['driver']
        host, port = self.props['host'], self.props['port']
        if format == 'jdbc':
            df.repartition(partition_num).write.format("jdbc") \
                .option("url", jdbc_url) \
                .option("dbtable", save_table) \
                .option("user", user) \
                .option("password", pwd) \
                .option("driver", driver) \
                .mode("append") \
                .option("batchsize", batchsize) \
                .option("isolationLevel", "NONE") \
                .save()
        elif format == 'doris':
            # 必须为8030端口
            df.repartition(partition_num).write.format("doris") \
                .option("doris.fenodes", f"172.28.164.24:8030") \
                .option("doris.table.identifier", save_table) \
                .option("user", user) \
                .option("password", pwd) \
                .option("sink.batch.size", batchsize) \
                .option("sink.max-retries", "3") \
                .save()


def write_hive_by_jdbc(df, table, props, partition_expr=None, logger=None):
    # 创建JDBC连接
    spark = df.sparkSession
    java_import(spark._jvm, "java.sql.DriverManager")

    # 加载Hive JDBC驱动
    spark._jvm.Class.forName( props['driver'])
    jdbc_url = props['jdbc_url']

    temp_view_name = "temp_data_" + str(int(time.time() * 1000))
    df.createOrReplaceTempView(temp_view_name)
    logger.info(f"创建临时视图: {temp_view_name}")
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
    logger.info(f"执行Hive SQL: {sql}")

    # 执行SQL
    stmt.execute(sql)
    logger.info(f"数据成功写入Hive分区 {partition_expr}")

    # 5. 清理临时视图
    spark.catalog.dropTempView(temp_view_name)
    logger.info(f"已清理临时视图: {temp_view_name}")