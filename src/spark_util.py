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

    spark = (SparkSession.builder
             .master('local[*]')
             .config('spark.jars', ','.join(PathConfig.SPARK_UDF_JAR))
             .config("spark.executor.memory", "24g")
             .config("spark.driver.memory", "2g")
             .config("spark.executor.cores", "8")
             .config("spark.executor.instances", "2")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.default.parallelism", "64")
             .config("spark.memory.fraction", "0.8")
             .config("spark.memory.storageFraction", "0.3")
             .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
             .config("spark.kryoserializer.buffer.max", "512m")
             .enableHiveSupport().getOrCreate())
    return spark