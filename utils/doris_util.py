# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2026/1/28 11:25
@Description: 
"""
import os.path
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import subprocess
import time
import pymysql

from conf.system import PathConfig


def run_curl_stream_load(
    user: str,
    password: str,
    fe_host: str,
    fe_port: int,
    db: str,
    table: str,
    file_path: str,
):
    label = f"load_recall_{int(time.time())}"
    url = f"http://{fe_host}:{fe_port}/api/{db}/{table}/_stream_load"

    cmd = [
        "curl",
        "--location-trusted",
        "-u", f"{user}:{password}",
        "-H", f"label:{label}",
        "-H", "column_separator:,",
        "-H", "columns: user_id, post_list, recall_partition, create_time, update_time, dt",
        "-T", file_path,
        "-X", "PUT",
        url,
    ]

    # capture_output=True 需要 Python 3.7+
    r = subprocess.run(cmd, text=True, capture_output=True)

    if r.returncode != 0:
        raise RuntimeError(
            "curl stream load failed\n"
            f"cmd: {' '.join(cmd)}\n"
            f"exit_code: {r.returncode}\n"
            f"stdout: {r.stdout}\n"
            f"stderr: {r.stderr}\n"
        )

    print("curl stdout:", r.stdout.strip())
    if r.stderr.strip():
        print("curl stderr:", r.stderr.strip())

    return r.stdout


def doris_exec_sql(host: str, port: int, user: str, password: str, sql: str):
    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        charset="utf8mb4",
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            print("SQL executed, affected rows:", cur.rowcount)
            conn.commit()
        print("execute succeed")
    finally:
        conn.close()


def doris_stream_load():
    # --------- 按你的环境修改 ---------
    FE_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
    FE_HTTP_PORT = 8030
    USER = "ai_cl_doris_offline_v2601"
    PASSWORD = "vd__s0isfoZe_1DT"

    DB = "tmp_ai"
    TABLE = "ai_muslim_algo_rec_recall_post_list_v1"

    # FILE_PATH = "/root/chenbingxin/internal_ai_muslim_algo_rec_recall_post_list.txt"

    # DB = "ai_muslim"
    # TABLE = "ai_muslim_algo_rec_recall_post_list_txt"

    from conf.system import PathConfig
    FILE_PATH = os.path.join(PathConfig.DATA_DIR, 'test_doris.csv')

    # Doris MySQL 端口通常 9030（如不同请改）
    DORIS_MYSQL_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
    DORIS_MYSQL_PORT = 3030

    DT = "2026-01-25"

    # 1) 直接调用 curl 执行 stream load
    run_curl_stream_load(
        user=USER,
        password=PASSWORD,
        fe_host=FE_HOST,
        fe_port=FE_HTTP_PORT,
        db=DB,
        table=TABLE,
        file_path=FILE_PATH,
    )

    # 2) 执行 SQL
    sql = f"""
INSERT INTO muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list
SELECT user_id, post_list, recall_partition, create_time, update_time, dt
FROM tmp_ai.ai_muslim_algo_rec_recall_post_list_v1
WHERE dt='{DT}';
""".strip()

    doris_exec_sql(
        host=DORIS_MYSQL_HOST,
        port=DORIS_MYSQL_PORT,
        user=USER,
        password=PASSWORD,
        sql=sql,
    )


def count_rows(props, tb, dt, msg):
    # sql = f"select count(1) c from {tb} where dt= '{dt}' "
    sql = f"select count(1) c from {tb}  "
    from utils.mysql_util import get_mysql_db_connector, to_pandas_with_chunks
    conn = get_mysql_db_connector('tmp_ai', **props)
    pdf = to_pandas_with_chunks(sql, conn=conn)
    rows = pdf.iloc[0,0]
    print(f"[{msg}], tb: {tb}, {rows} rows, pdf: {pdf}")

    sql1 = f"select * from {tb} limit 1000 "
    pdf1 = to_pandas_with_chunks(sql1, conn=conn)
    print(f"pdf1: {pdf1.shape[0]} rows:\n{pdf1.head(20)}")
    return rows


def main():
    # --------- 按你的环境修改 ---------
    FE_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
    FE_HTTP_PORT = 8030
    USER = "ai_cl_doris_offline_v2601"
    PASSWORD = "vd__s0isfoZe_1DT"

    DB = "tmp_ai"
    TABLE = "ai_muslim_algo_rec_recall_post_list_v1"

    # FILE_PATH = "/root/chenbingxin/internal_ai_muslim_algo_rec_recall_post_list.txt"

    # DB = "ai_muslim"
    # TABLE = "ai_muslim_algo_rec_recall_post_list_txt"

    from conf.system import PathConfig
    FILE_PATH =  os.path.join(PathConfig.DATA_DIR, 'test_doris.csv')
    print(f'stream upload path: {FILE_PATH}')

    # Doris MySQL 端口通常 9030（如不同请改）
    DORIS_MYSQL_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
    DORIS_MYSQL_PORT = 3030

    DT = "2026-01-26"

    # 1) 直接调用 curl 执行 stream load
    run_curl_stream_load(
        user=USER,
        password=PASSWORD,
        fe_host=FE_HOST,
        fe_port=FE_HTTP_PORT,
        db=DB,
        table=TABLE,
        file_path=FILE_PATH,
    )


    # cl:查看(数据量,后续去除)
    props = {
        'host': DORIS_MYSQL_HOST,
        'port': DORIS_MYSQL_PORT,
        'user': USER,
        'password': PASSWORD,
    }
    count_rows(props, 'tmp_ai.ai_muslim_algo_rec_recall_post_list_v1', DT, 'before')
    count_rows(props, 'muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list', DT, 'before')


    # 2) 执行 SQL
    sql = f"""
INSERT INTO muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list
SELECT user_id, post_list, recall_partition, create_time, update_time, dt
FROM tmp_ai.ai_muslim_algo_rec_recall_post_list_v1
WHERE dt='{DT}';
""".strip()

    doris_exec_sql(
        host=DORIS_MYSQL_HOST,
        port=DORIS_MYSQL_PORT,
        user=USER,
        password=PASSWORD,
        sql=sql,
    )

    count_rows(props, 'tmp_ai.ai_muslim_algo_rec_recall_post_list_v1', DT,'after')
    count_rows(props, 'muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list', DT,'after')


if __name__ == "__main__":
    main()