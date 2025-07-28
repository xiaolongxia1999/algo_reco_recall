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
