# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 10:23
@Description: 
"""

import datetime

import addict
import pandas as pd
from pyhive import hive
from ruamel.yaml import YAML
import zstandard as zstd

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


def compress(s):
    """
    字符串压缩
    :param s:
    :return:
    """
    cctx = zstd.ZstdCompressor(level=22)  # 最高压缩级别
    compressed = cctx.compress(s.encode("utf-8"))

    # todo:工程解压
    dctx = zstd.ZstdDecompressor()
    decompressed = dctx.decompress(compressed).decode("utf-8")
    assert decompressed == s
    return compressed

