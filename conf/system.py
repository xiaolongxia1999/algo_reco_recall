# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/10 11:31
@Description: 
"""

import os
import os.path as osp
from collections import defaultdict

import pyspark

ENV_TYPE = os.environ.get('ENV_TYPE', 'dev')


class PathConfig(object):
    """程序运行所使用的路径"""
    ROOT_DIR = osp.dirname(osp.dirname(osp.abspath(__file__)))
    CONF_DIR = osp.join(ROOT_DIR, 'conf')
    DATA_DIR = osp.join(ROOT_DIR, 'data')
    LIB_DIR = osp.join(ROOT_DIR, 'lib')
    LOG_DIR = osp.join(ROOT_DIR, 'log')
    MODEL_DIR = osp.join(ROOT_DIR, 'model')
    SQL_DIR = osp.join(ROOT_DIR, 'sql')
    TMP_DIR = osp.join(ROOT_DIR, 'tmp')

    SPARK_UDF_JAR = [
        osp.join(LIB_DIR, 'jar', 'mysql-connector-java-5.1.49.jar'),
        osp.join(LIB_DIR, 'jar', 'spark-doris-connector-spark-3.3-25.0.0.jar'),
        osp.join(LIB_DIR, 'jar', 'hive-exec-2.1.1.jar'),
        osp.join(LIB_DIR, 'jar', 'hive-metastore-2.1.1.jar'),
        # osp.join(LIB_DIR, 'jar', 'hive-jdbc-2.1.1-cdh6.3.2-standalone.jar'),
        # osp.join(LIB_DIR, 'jar', 'hive-jdbc-2.1.1-cdh6.3.2.jar'),
        # osp.join(LIB_DIR, 'jar', 'zml-feature-udf-1.7.6.jar'),
        # osp.join(LIB_DIR, 'jar', 'zml-feature-udf-spark-1.7.6.jar')
    ]


class SparkConfig(object):
    """Spark相关配置"""
    IS_SPARK3 = True if pyspark.__version__.split('.')[0] == '3' else False
    DEBUG = False
    REGISTERED_JAVAUDF = set()
    PROCESSED_FEATURE = defaultdict(set)
