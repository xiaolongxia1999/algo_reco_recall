# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/9/17 16:52
@Description:
"""

import pymysql
import pandas as pd
import polars as pl
from pymysql.cursors import SSCursor


def get_mysql_db_connector(db=None, **props):
    db = db if db is not None else props['database']
    conn = pymysql.connect(host=props['host'],
                         user=props['user'],
                         password=props['password'],
                         port=props['port'],
                         charset="utf8",
                         database=db
                         )
    return conn


def to_pandas(query, conn, return_dataframe=True):
    cursor = conn.cursor()
    cursor.execute(query)
    conn.commit()
    print(f"执行sql成功: {query}")
    if return_dataframe:
        res = cursor.fetchall()
        headers = [i[0] for i in cursor.description]
        pdf = pd.DataFrame(res, columns=headers)
        return pdf


def to_pandas_with_chunks(query, conn, chunk_size = 1000, to_polars=False):
    """
    分批查询大表
    Args:
        query:
        conn:
        chunk_size:
        to_polars(bool): 加速后续操作

    Returns:

    """
    try:
        # 使用 SSCursor (无缓冲游标) 避免内存占用过高
        cursor = conn.cursor(cursor=SSCursor)

        # 执行查询
        cursor.execute(query)

        # 获取列名
        column_names = [desc[0] for desc in cursor.description]

        # 分批读取数据
        data_chunks = []

        while True:
            rows = cursor.fetchmany(chunk_size)
            if not rows:
                break

            # 将当前批次转换为 DataFrame
            df_chunk = pd.DataFrame(rows, columns=column_names)
            data_chunks.append(df_chunk)

            print(f"已读取 {len(df_chunk)} 行，累计 {sum(len(chunk) for chunk in data_chunks)} 行")

        # 合并所有批次
        if data_chunks:
            final_df = pd.concat(data_chunks, ignore_index=True)
        else:
            final_df = pd.DataFrame(columns=column_names)

        if to_polars:
            return pl.from_pandas(final_df)

        cursor.close()
        return final_df

    except Exception as e:
        print(f"数据库错误: {e}")
        return None
