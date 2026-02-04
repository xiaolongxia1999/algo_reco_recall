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
        # "-H", "columns: user_id, post_list, recall_partition, create_time=str_to_date(create_time, '%Y-%m-%d %H:%i'), update_time=str_to_date(update_time, '%Y-%m-%d %H:%i'), dt",
        "-H", "columns: user_id, post_list, recall_partition, create_time, update_time, dt",
        "-H", "trim_double_quotes:true",
        # "-H", "max_filter_ratio:0.001",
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


def count_rows(props, tb, dt, db, msg):
    # sql = f"select count(1) c from {tb} where dt= '{dt}' "
    sql = f"select count(1) c from {tb}  "
    from utils.mysql_util import get_mysql_db_connector, to_pandas_with_chunks
    conn = get_mysql_db_connector(db, **props)
    pdf = to_pandas_with_chunks(sql, conn=conn)
    rows = pdf.iloc[0,0]
    print(f"[{msg}], tb: {tb}, {rows} rows, pdf: {pdf}")

    sql1 = f"select * from {tb} limit 1000 "
    pdf1 = to_pandas_with_chunks(sql1, conn=conn)
    print(f"pdf1: {pdf1.shape[0]} rows:\n{pdf1.head(20)}")
    return rows


def gen_data():
    size = 10000
    import pandas as pd
    import numpy as np
    line = """32926381,H4sIAH98dWkC/0WQwW1FMQgEW4n+OUTGgIF0gwE3EaX3WIr0/mUvjHbE/rwSd6vkAF1NwPPGdp2A7ataOiPW6/sDv8bnx2srucgkICYGXgMhNgloIs4cfCzygbuO1bCGnlbAXhP2WAsE1zVkmmY88DJp92mgvi9M7uDdBbKCZp17HOeBp2Hn9uudsoHzKLjygdHJVt1M9m7G4StxKszj90FSA0tLaKmdasvZ+4HDKZ2KwOsG60lwngyO20p3o4Y98NiMQksgQ+xO5wZRY14HGl+Fl453M4tLGMNOFmCmgMgtQLsieSAP3u+di0bs5VBqtxmzINAOiAUfPYQX/4d//wCWjkyLwgEAAA==,node2vec,2026-01-25 2:13,2026-01-25 2:13,2026-01-25"""
    b = [[i.strip() for i in line.split(',')]] * size
    pdf = pd.DataFrame(b, columns=list('ABCDEF'))

    pdf['A'] = [str(i) for i in np.random.randint(1, high=100000000,size=pdf.shape[0], dtype=int).tolist()]
    FILE_PATH =  os.path.join(PathConfig.DATA_DIR, 'test_doris_hgen.csv')
    pdf.to_csv(FILE_PATH, index=False, header=False)
    print(f"gen done: {FILE_PATH}")


def clean_temp_table(tb, host, port, user, password):
    sql = f""" truncate table {tb} """
    doris_exec_sql(
        host=host,
        port=port,
        user=user,
        password=password,
        sql=sql,
    )
    print(f"truncate {tb} done!")


# def main():
#     # --------- 按你的环境修改 ---------
#     FE_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
#     FE_HTTP_PORT = 8030
#     USER = "ai_cl_doris_offline_v2601"
#     PASSWORD = "vd__s0isfoZe_1DT"
#
#     DB = "tmp_ai"
#     TABLE = "ai_muslim_algo_rec_recall_post_list_v1"
#
#     # FILE_PATH = "/root/chenbingxin/internal_ai_muslim_algo_rec_recall_post_list.txt"
#
#     # DB = "ai_muslim"
#     # TABLE = "ai_muslim_algo_rec_recall_post_list_txt"
#
#     from conf.system import PathConfig
#     FILE_PATH =  os.path.join(PathConfig.DATA_DIR, 'test_doris_hgen.csv')
#     print(f'stream upload path: {FILE_PATH}')
#
#     # Doris MySQL 端口通常 9030（如不同请改）
#     DORIS_MYSQL_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
#     DORIS_MYSQL_PORT = 3030
#
#     DT = "2026-01-26"
#
#     # 1) 直接调用 curl 执行 stream load
#     run_curl_stream_load(
#         user=USER,
#         password=PASSWORD,
#         fe_host=FE_HOST,
#         fe_port=FE_HTTP_PORT,
#         db=DB,
#         table=TABLE,
#         file_path=FILE_PATH,
#     )
#
#
#
#     import time
#     time.sleep(20)
#     # cl:查看(数据量,后续去除)
#     props = {
#         'host': DORIS_MYSQL_HOST,
#         'port': DORIS_MYSQL_PORT,
#         'user': USER,
#         'password': PASSWORD,
#     }
#     count_rows(props, 'tmp_ai.ai_muslim_algo_rec_recall_post_list_v1', DT, 'before')
#     count_rows(props, 'muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list', DT, 'before')
#
#
#     # 2) 执行 SQL
#     sql = f"""
# INSERT INTO muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list
# SELECT user_id, post_list, recall_partition, create_time, update_time, dt
# FROM tmp_ai.ai_muslim_algo_rec_recall_post_list_v1
# WHERE dt='{DT}';
# """.strip()
#
#     doris_exec_sql(
#         host=DORIS_MYSQL_HOST,
#         port=DORIS_MYSQL_PORT,
#         user=USER,
#         password=PASSWORD,
#         sql=sql,
#     )
#
#     count_rows(props, 'tmp_ai.ai_muslim_algo_rec_recall_post_list_v1', DT,'after')
#     count_rows(props, 'muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list', DT,'after')


def run(dt, middle_tb, TARGET_MIDDLE_TB, FILE_PATH):
    # --------- 按你的环境修改 ---------
    FE_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
    FE_HTTP_PORT = 8030
    USER = "ai_cl_doris_offline_v2601"
    PASSWORD = "vd__s0isfoZe_1DT"

    # Doris MySQL 端口通常 9030（如不同请改）
    DORIS_MYSQL_HOST = "nlb-wnz7qrvegvzgotyrd1.eu-central-1.nlb.aliyuncs.com"
    DORIS_MYSQL_PORT = 3030

    # middle_tb = "tmp_ai.ai_muslim_algo_rec_recall_post_list_v1"
    # TARGET_MIDDLE_TB = 'muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list'

    DB, TABLE = middle_tb.split('.')

    print(f'stream upload path: {FILE_PATH}')


    clean_temp_table(middle_tb, DORIS_MYSQL_HOST, DORIS_MYSQL_PORT, USER, PASSWORD)
    # clean_temp_table(TARGET_MIDDLE_TB, DORIS_MYSQL_HOST, DORIS_MYSQL_PORT, USER, PASSWORD)

    # 0):查看数据量
    props = {
        'host': DORIS_MYSQL_HOST,
        'port': DORIS_MYSQL_PORT,
        'user': USER,
        'password': PASSWORD,
    }
    count_rows(props, middle_tb, dt, 'tmp_ai','before')
    # count_rows(props, TARGET_MIDDLE_TB, dt, 'ai_muslim','before')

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

    import time
    time.sleep(10)

    # 2) 执行 SQL
    sql = f"""
        INSERT INTO {TARGET_MIDDLE_TB}
        SELECT user_id, post_list, recall_partition, create_time, update_time, dt
        FROM {middle_tb}
        WHERE dt='{dt}'
        """.strip()
    print(f"middle_tb: {middle_tb}, TARGET_MIDDLE_TB: {TARGET_MIDDLE_TB}")
    print(f"insert to target sql: {sql}")

    doris_exec_sql(
        host=DORIS_MYSQL_HOST,
        port=DORIS_MYSQL_PORT,
        user=USER,
        password=PASSWORD,
        sql=sql,
    )

    count_rows(props, middle_tb, dt, 'tmp_ai','after')
    # count_rows(props, TARGET_MIDDLE_TB, dt, 'ai_muslim','after')



if __name__ == "__main__":

    # gen_data()

    # main()

    run('2026-01-25', 'tmp_ai.ai_muslim_algo_rec_recall_post_list_v1', 'muslim.tmp_ai.ai_muslim_algo_rec_recall_post_list', os.path.join(PathConfig.DATA_DIR, 'test_doris_hgen.csv'))
