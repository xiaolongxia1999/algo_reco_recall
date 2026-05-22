# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 10:23
@Description: 
"""

import gzip
import base64

def read_yml_as_dict(path):
    # 避免在仅使用压缩/解压工具时强依赖这些第三方包
    import addict
    from ruamel.yaml import YAML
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
    import pandas as pd
    from pyhive import hive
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


def decompress_from_gzip_base64(base64_data, encoding: str = 'utf-8', errors: str = 'replace') -> str:
    """
    gzip+base64解码
    :param base64_data:
    :return:
    """
    # base64.b64decode 支持 str/bytes；这里保证最终返回 str（避免外部拿到 bytes 误当“二进制流”）。
    compressed_data = base64.b64decode(base64_data)
    decompressed_data = gzip.decompress(compressed_data)
    try:
        return decompressed_data.decode(encoding, errors=errors)
    except Exception:
        # 极端情况下 encoding 参数异常/None，兜底为 utf-8
        return decompressed_data.decode('utf-8', errors='replace')
