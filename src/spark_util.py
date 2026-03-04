# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/15 17:58
@Description: 
"""

import os
from pyspark.sql import SparkSession
from conf.system import PathConfig


def _init_spark():
    local_dir = os.path.join(PathConfig.TMP_DIR, 'tmp_spark')
    spark = (SparkSession.builder
             .master('local[*]')
             .config('spark.jars', ','.join(PathConfig.SPARK_UDF_JAR))
             .config('spark.local.dir', local_dir)
             .config("spark.executor.memory", "24g")
             .config("spark.driver.memory", "8g")
             .config("spark.executor.cores", "8")
             .config("spark.executor.instances", "2")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.default.parallelism", "64")
             .config("spark.memory.fraction", "0.8")
             .config("spark.memory.storageFraction", "0.3")
             .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
             .config("spark.kryoserializer.buffer.max", "1024m")
             .config("hive.server2.protocol.version", "V5")
             .config("spark.driver.extraJavaOptions", "-Xss8m")
             .config("spark.executor.extraJavaOptions", "-Xss8m")
             .config("spark.sql.parquet.compression.codec", "none")
             .config("spark.driver.maxResultSize", "2g")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
             .config("spark.driver.extraJavaOptions",
                                                "--add-opens=java.base/java.nio=ALL-UNNAMED") 
             .config("spark.executor.extraJavaOptions",
                                                "--add-opens=java.base/java.nio=ALL-UNNAMED")           
             .enableHiveSupport().getOrCreate())

    # .config("spark.sql.parquet.compression.codec", "lz4")

    spark.sparkContext.setLogLevel("INFO")
    return spark


if __name__ == '__main__':

    spark = _init_spark()
    query = """ select * from dwd_muslim.dwd_muslim_kafka__ch_user_keep_incr limit 10 """
    df = spark.read \
            .format('jdbc') \
            .option("url", "jdbc:hive2://172.28.22.53:10000/default") \
            .option("driver", "org.apache.hive.jdbc.HiveDriver") \
            .option("query", query) \
            .option("user", "ai_muslim_v202507") \
            .option("password", "ai_muslim_1234") \
            .load()
    # .option("dbtable", db_table) \
    df.show()