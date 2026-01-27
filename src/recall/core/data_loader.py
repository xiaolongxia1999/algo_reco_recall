# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 14:52
@Description: 
"""

import os
import os.path
import random
import traceback

import pandas as pd
import numpy as np
from pyspark.sql import functions as F
import pyarrow as pa
import pyarrow.orc as orc


from conf.system import PathConfig
from spark_util import _init_spark
from utils import hive_util
from utils.time_util import timing


class HiveHelper:

    def __init__(self, hive_conn, hdfs_conf):
        self.conn = hive_conn
        self.hdfs_conf = hdfs_conf
        self.hdfs_url = self.get_hdfs_url()
        self.user = hdfs_conf.user
        self.password = hdfs_conf.password
        self.remote_root = '/tmp/load'

    def get_hdfs_url(self):
        return f"http://{self.hdfs_conf.host}:{self.hdfs_conf.port}"

    def pandas_to_orc(self, df, filepath, index=False):
        """
        将Pandas DataFrame转换为ORC格式文件

        Args:
            df: Pandas DataFrame
            filepath: 输出的ORC文件路径
            index: 是否包含DataFrame的索引
        """

        try:
            # # 将DataFrame转换为PyArrow Table（可选择是否包含索引）
            # table = pa.Table.from_pandas(df, preserve_index=index)
            #
            # # 写入ORC文件
            # orc.write_table(table, filepath, compression='snappy')
            #
            # print(f"成功写入ORC文件: {filepath}")
            # print(f"数据形状: {df.shape}, 文件大小: {self.get_file_size(filepath)}")
            # return True

            import pyorc
            import tempfile
            cols = df.columns.tolist()
            with tempfile.NamedTemporaryFile(suffix='.orc', delete=False) as f:
                local_orc_path = f.name
                # 定义与Hive表完全一致的schema
                fields = ','.join([f'{i}:string' for i in cols])
                schema = f"struct<{fields}>"
                with pyorc.Writer(open(local_orc_path, 'wb'), schema,
                                  compression=pyorc.CompressionKind.SNAPPY) as writer:
                    for _, row in df.iterrows():
                        writer.write([row[c] for c in cols])
            print(f"ORC文件已生成: {local_orc_path}")

        except Exception as e:
            print(f"❌ 写入ORC文件失败: {e}")
            return False

    def get_file_size(self, filepath):
        """获取文件大小"""
        import os
        if os.path.exists(filepath):
            size = os.path.getsize(filepath)
            if size < 1024:
                return f"{size} B"
            elif size < 1024 * 1024:
                return f"{size / 1024:.2f} KB"
            else:
                return f"{size / (1024 * 1024):.2f} MB"
        return "0 B"

    def _save_local(self, df, local_path, delimiter=',', format='orc'):
        """保存pandas.DataFrame到本地文件"""
        if os.path.exists(local_path):
            os.remove(local_path)
        if format == 'orc':
            self.pandas_to_orc(df, local_path, index=False)
        elif format == 'csv':
            with open(local_path, mode='w', encoding='utf-8') as fw:
                # 处理空值，Hive使用\N表示NULL
                df = df.replace({pd.NA: '\\N', np.nan: '\\N', None: '\\N'})
                df.to_csv(fw, sep=delimiter, header=False, index=False,
                          na_rep='\\N', encoding='utf-8')
        else:
            raise ValueError(f"unknown format {format}")

    def upload(self, local_path):
        cmd = f"""
          curl -u {self.user}:{self.password} -F "file=@{local_path}" "{self.hdfs_url}/put?path=/"
        """
        ret = os.system(cmd)
        if ret != 0:
            raise Exception(f"failed to upload {local_path}, ret code: {ret}")
        file = local_path.split('/')[-1]
        remote_path = f'{self.remote_root}/{file}'
        return remote_path

    def to_hive(self, remote_path, table, partition_col, dt, logger=None):
        """  curl -u demo:demo123 "http://172.28.22.85:18082/list?path=/" """
        cursor = self.conn.cursor()
        try:
            # query = f"""
            #     LOAD DATA INPATH 'http://172.28.22.85:18082{remote_path}'
            #     OVERWRITE INTO TABLE {table}
            #     PARTITION ({partition_col}='{dt}')
            # """
            # print(f"load data inpath query {query}")

            query = f"""
                LOAD DATA INPATH '{remote_path}'
                OVERWRITE INTO TABLE {table}
                PARTITION ({partition_col}='{dt}')
            """
            print(f"load data inpath query {query}")

            cursor.execute(query)
            self.conn.commit()
        except Exception as e:
            print(f"faild to save hive: {e}")

    def delete(self, path):
        if os.path.exists(path):
            os.remove(path)

    def save(self, pdf, table, dt, delimiter=',', format='csv', partition_col='dt', logger=None):

        local_path = os.path.join(PathConfig.TMP_DIR, 'tmpfile.csv')

        if partition_col in pdf.columns:
            pdf.drop(columns=[partition_col], inplace=True)
        self._save_local(pdf, local_path, delimiter, format=format)
        remote_path = self.upload(local_path)
        self.to_hive(remote_path, table, partition_col=partition_col, dt=dt, logger=logger)

        # self.delete(local_path)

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

def test_hive_hdfs():
    # todo:测试报错：        # todo:报错：pyhive.exc.OperationalError: TExecuteStatementResp(status=TStatus(statusCode=3, infoMessages=["*org.apache.hive.service.cli.HiveSQLException:Error while compiling statement: FAILED: SemanticException Line 2:21 Invalid path ''/tmp/load/tmpfile.orc'': No files matching path hdfs://eu-dw-aliyun/tmp/load/tmpfile.orc:17:16", 'org.apache.hive.service.cli.operation.Operation:toSQLException:Operation.java:329', 'org.apache.hive.service.cli.operation.SQLOperation:prepare:SQLOperation.java:207', 'org.apache.hive.service.cli.operation.SQLOperation:runInternal:SQLOperation.java:290', 'org.apache.hive.service.cli.operation.Operation:run:Operation.java:260', 'org.apache.hive.service.cli.session.HiveSessionImpl:executeStatementInternal:HiveSessionImpl.java:505', 'org.apache.hive.service.cli.session.HiveSessionImpl:executeStatement:HiveSessionImpl.java:480', 'org.apache.hive.service.cli.CLIService:executeStatement:CLIService.java:270', 'org.apache.hive.service.cli.thrift.ThriftCLIService:ExecuteStatement:ThriftCLIService.java:508', 'org.apache.hive.service.rpc.thrift.TCLIService$Processor$ExecuteStatement:getResult:TCLIService.java:1437', 'org.apache.hive.service.rpc.thrift.TCLIService$Processor$ExecuteStatement:getResult:TCLIService.java:1422', 'org.apache.thrift.ProcessFunction:process:ProcessFunction.java:39', 'org.apache.thrift.TBaseProcessor:process:TBaseProcessor.java:39', 'org.apache.hive.service.auth.TSetIpAddressProcessor:process:TSetIpAddressProcessor.java:56', 'org.apache.thrift.server.TThreadPoolServer$WorkerProcess:run:TThreadPoolServer.java:286', 'java.util.concurrent.ThreadPoolExecutor:runWorker:ThreadPoolExecutor.java:1149', 'java.util.concurrent.ThreadPoolExecutor$Worker:run:ThreadPoolExecutor.java:624', 'java.lang.Thread:run:Thread.java:748', "*org.apache.hadoop.hive.ql.parse.SemanticException:Line 2:21 Invalid path ''/tmp/load/tmpfile.orc'': No files matching path hdfs://eu-dw-aliyun/tmp/load/tmpfile.orc:22:6", 'org.apache.hadoop.hive.ql.parse.LoadSemanticAnalyzer:applyConstraintsAndGetFiles:LoadSemanticAnalyzer.java:157', 'org.apache.hadoop.hive.ql.parse.LoadSemanticAnalyzer:analyzeInternal:LoadSemanticAnalyzer.java:236', 'org.apache.hadoop.hive.ql.parse.BaseSemanticAnalyzer:analyze:BaseSemanticAnalyzer.java:250', 'org.apache.hadoop.hive.ql.Driver:compile:Driver.java:597', 'org.apache.hadoop.hive.ql.Driver:compileInternal:Driver.java:1425', 'org.apache.hadoop.hive.ql.Driver:compileAndRespond:Driver.java:1398', 'org.apache.hive.service.cli.operation.SQLOperation:prepare:SQLOperation.java:205'], sqlState='42000', errorCode=40000, errorMessage="Error while compiling statement: FAILED: SemanticException Line 2:21 Invalid path ''/tmp/load/tmpfile.orc'': No files matching path hdfs://eu-dw-aliyun/tmp/load/tmpfile.orc"), operationHandle=None)
    from utils.common_util import read_yml_as_dict

    hive_conn, _ = hive_util.get_connection()
    hdfs_conf = read_yml_as_dict(os.path.join(PathConfig.CONF_DIR, 'common.yaml')).hdfs
    helper = HiveHelper(hive_conn, hdfs_conf)

    # fpath = '/Users/yalla/PycharmProjects/muslim_reco_recall/data/hdfs_data.xlsx'
    # pdf = pd.read_excel(fpath)
    data = [
        {'user_id': 132136794,
         'post_list': 'H4sIANj4LGkC/03RXU5FMQgE4K2Y+ywGWmjB3fDXTRj3bhOTo+9fJjPw9dKDJVYHprEBx0SwQAPdeWjZ3Ez8+nyjD3x/e2mfgRkJGUuBuxC8kKCc1/By12EPRgnhipvM4TdZNkTrAD42yWuGdT040MWUJ5CoAM8usLUEVhZNFaXMv2RfgXuqAumYwDrkdk4FpXNiHjPZ+eDbCgcLQqshsJzruv0mE107MpkePOh0axRUFwObHPAlCua9l9tK/oeR9U4ph9m77zXwQJhPQPQqbiESfzDdOVY4oLMTGPe9xkaGtdqGpJ876cFmcZCkYOy8NY7ef2TflTgjGjmp8Rd//wCXMR7uwgEAAA==',
         'recall_partition': 'node2vec', 'create_time': pd.Timestamp('2025-12-01 02:08:28'),
         'update_time': pd.Timestamp('2025-12-01 02:08:28'), 'dt': pd.Timestamp('2025-12-01 00:00:00')},
        {'user_id': 132137821,
         'post_list': 'H4sIANj4LGkC/01VTc4kNwi9yuhbh8jGGOy5DRh8iSh3z6tR1NWL3rSeKHh//ufnXmkut1FlXhKLoDiD6e4xovnRvPXz+1f/u/3160fv3aYraG6bJHmK1u6XFrOsLZqa9gFv89tqTer3mdy3kp89SP2wjnk8xv6A5ZyewkXXqpOoC60mg2KsI7Jc7fgH3O7ulevQWmxYw7BB00M3lTViljT5gI3bEUuh7HNj8nZaaklqdVdMLz36AUe/y303siwcWPdSaAdYN3OVccn6gKfNYJ2T8FOSOwILpVNIjN7G7rte6lhX8lFMvgo2sm9M5k6GU8J77uHv5Kp5VY9Qw/8EgRrFwr2Hj42ZATJe6i5ODshEfgfW6AJedAmZjeCW6ttesM2Z1+QSPgeejxnkBjneR7M1h9e5Xwfq3c2LcuxDwokDOZKYeVzcq3v1D3gZRIs5aCR0E4yGN/wSztu+tNq18XrjsDftg9qzgbB0WqMNqsrHHKk1+AOG+Bk4gzp37Cyz0z5QpmApnDgg5HmpW9YHKwN8kwTE0CqYevqZxqfUln/x7BaCDXwq5G5xaHMBfG+/B4HI8R44c3IpD+qiAZ4dB0Z3qL/tjqkNjnwPLKnRxyKNVQAnk68BNrJFIRB69us6TrW+APbVnGSqk8cVRHIUp52j641V2yda7YCROuR2R0gSoqRXZKrGmfF1YJk5sgrrQkHMoahmdMsbzhCI8Hoj1oG3hCns+jPZaEsY8lvWkHXo/+VnyAfXKvFK8Gz7YaMxtkdueQxJeXmeFTw7bJGtHm/Ap36xc2+SgU3mktd1C54Hu5eOoIdgfsizZVHpTEgAuXZ7wQI+HMGGL5HuBpwfA5jFqx+U2ldgnzorRqx6znpKBl3XEYNVA+XV9PJ8wZ0hM2NocP9zltK+E1sdh3q9NbjyXWOP3kcHYbPBogVldh2kNvis8liDX/Nr6AIPhnQfGKmtJC/0RrFZzseg951sN1lGIlb3T2AnwLAaFvfwGfhKvpMzba/9JxqSTyMh2C0mpcCPirZc9U4eag67DPIcML9cJhi5QPYdpdH7vS/PI1G4ggOjN9RXQ8BCMB4+wtqKeMd8wXtB1Gx0NtYVD328scHzts4Tj8z4WiNtYblGXLC8tHnIpTdqZvhWXVDy9QAx3zgLXYcGIUGxoEVh1qpxAg8IXq63N3I9eeqTdgtM3lBw4SVB3ewcfoLv+f+Z+Pc/Ub1BSggHAAA=',
         'recall_partition': 'node2vec', 'create_time': pd.Timestamp('2025-12-01 02:08:28'),
         'update_time': pd.Timestamp('2025-12-01 02:08:28'), 'dt': pd.Timestamp('2025-12-01 00:00:00')}
    ]
    pdf = pd.DataFrame(data)

    dt = '2025-08-01'
    table = 'ai_muslim.ai_muslim_algo_rec_recall_post_list_txt'
    helper.save(pdf, table, dt, delimiter=',', format='csv')


if __name__ == '__main__':

    # _read_data_hive()

    # spark = _init_spark()

    test_hive_hdfs()
