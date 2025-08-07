# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 10:23
@Description: 
"""

import gzip
import base64

import addict
import pandas as pd
from pyhive import hive
from ruamel.yaml import YAML


def read_yml_as_dict(path):
    with open(path, 'r') as f:
        yml = YAML().load(f)
        dic = addict.Addict(yml)
        f.close()
    return dic


def read_hive(path, sql):
    """
    pyhive读取hive
    :param path(str): 配置文件路径
    :param sql(str): 查询语句
    :return: pandas.DataFrame
    """
    hive_props = read_yml_as_dict(path)['hive']
    jdbc_url = hive_props.pop('jdbc_url')
    host, port = jdbc_url.split('//', maxsplit=1)[1].rsplit('/', maxsplit=1)[0].split(':')
    hive_props.update({'host': host, 'port': port})
    conn = hive.connect(**hive_props, auth='LDAP')
    pdf = pd.read_sql(sql, conn)
    conn.close()
    return pdf


def compress_to_gzip_base64(data: str) -> str:
    """
    gzip+base64编码
    :param data:
    :return:
    """
    data_bytes = data.encode('utf-8')
    compressed_data = gzip.compress(data_bytes)
    base64_data = base64.b64encode(compressed_data).decode('utf-8')
    return base64_data


def decompress_from_gzip_base64(base64_data: str) -> str:
    """
    gzip+base64解码
    :param base64_data:
    :return:
    """
    compressed_data = base64.b64decode(base64_data)
    decompressed_data = gzip.decompress(compressed_data)
    return decompressed_data.decode('utf-8')
