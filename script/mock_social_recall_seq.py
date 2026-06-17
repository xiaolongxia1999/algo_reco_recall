#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
社交召回 mock 数据快速写入（17 万用户量级）

用法:
  python script/mock_social_recall_seq.py --table common_follow   # 共同关注
  python script/mock_social_recall_seq.py --table common_friend   # 共同好友
  python script/mock_social_recall_seq.py --table single_follow   # 单向关注
  python script/mock_social_recall_seq.py --table all             # 三张表依次写入

依赖: sql/mock/mysql/conf.yaml 中的 datasource.muslim_recommend 配置
源表: muslim_recommend.social_user_feature
"""

from __future__ import annotations

import argparse
import os
import os.path as osp
import sys
import tempfile
import time

import numpy as np
from ruamel.yaml import YAML

ROOT_DIR = osp.dirname(osp.dirname(osp.abspath(__file__)))
DEFAULT_MYSQL_CONF = osp.join(ROOT_DIR, "sql", "mock", "mysql", "conf.yaml")
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from utils.mysql_util import get_mysql_db_connector


def parse_jdbc_mysql_url(url: str) -> tuple[str, int, str]:
    prefix = "jdbc:mysql://"
    if not url.startswith(prefix):
        raise ValueError(f"unsupported jdbc url: {url}")
    rest = url[len(prefix) :]
    host_port, _, db_part = rest.partition("/")
    database = db_part.split("?", 1)[0]
    if ":" in host_port:
        host, port_str = host_port.rsplit(":", 1)
        port = int(port_str)
    else:
        host, port = host_port, 3306
    return host, port, database


def load_mysql_props(conf_path: str | None = None) -> dict:
    path = conf_path or DEFAULT_MYSQL_CONF
    with open(path, "r", encoding="utf-8") as f:
        cfg = YAML().load(f)["datasource"]["muslim_recommend"]
    host, port, database = parse_jdbc_mysql_url(cfg["url"])
    return {
        "host": host,
        "port": port,
        "user": cfg["username"],
        "password": cfg["password"],
        "database": database,
    }

SOURCE_SQL = """
SELECT user_id
FROM muslim_recommend.social_user_feature
WHERE user_id IS NOT NULL
ORDER BY user_id
""".strip()

TABLE_META = {
    "common_follow": {
        "table": "muslim_recommend.ai_muslim_algo_social_recall_common_follow_seq",
        "seq_col": "common_follow_seq",
    },
    "common_friend": {
        "table": "muslim_recommend.ai_muslim_algo_social_recall_common_friend_seq",
        "seq_col": "friend_seq",
    },
    "single_follow": {
        "table": "muslim_recommend.ai_muslim_algo_social_recall_single_follow_seq",
        "seq_col": "follow_seq",
    },
}

K_SLOTS = 2
# 每张表独立 (target_step, uid_step, salt)，保证同一 user_id 在三张表召回的人不同
TABLE_PAIR_CFG = {
    "common_follow": (15937, 27183, 0),
    "common_friend": (7919, 18233, 5003),
    "single_follow": (21211, 9521, 11027),
}


def _log(msg: str) -> None:
    print(msg, flush=True)


def fetch_user_ids(conn) -> np.ndarray:
    with conn.cursor() as cur:
        cur.execute(SOURCE_SQL)
        rows = cur.fetchall()
    if not rows:
        raise SystemExit("social_user_feature 无有效 user_id")
    return np.array([int(r[0]) for r in rows], dtype=np.int64)


def build_pairs(
    user_arr: np.ndarray, table: str
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n = user_arr.shape[0]
    target_step, uid_step, salt = TABLE_PAIR_CFG[table]
    idx = np.arange(n, dtype=np.int64)
    ks = np.arange(1, K_SLOTS + 1, dtype=np.int64)
    target_idx = (idx[:, None] + ks[None, :] * target_step + salt) % n
    uid_idx = (target_idx + ks[None, :] * uid_step + 7 + salt) % n
    return user_arr, user_arr[target_idx], user_arr[uid_idx]


def _friend_score(i: int, target_uid: int, j: int) -> int:
    return (i * 31 + target_uid * 17 + j) % 5 + 1


def _follow_elapsed_sec(i: int, target_uid: int, j: int) -> int:
    return ((i * 31 + target_uid * 17 + j) % 100 + 1) * 86400


def build_seq_rows(table: str, src: np.ndarray, tgt: np.ndarray, uid: np.ndarray) -> list[tuple[int, str]]:
    n = src.shape[0]
    rows: list[tuple[int, str]] = [None] * n  # type: ignore[list-item]

    if table == "common_follow":
        for i in range(n):
            rows[i] = (
                int(src[i]),
                "{"
                + ",".join(
                    f'"{tgt[i, j]}":{{"score":1.0,"uid":{uid[i, j]}}}' for j in range(K_SLOTS)
                )
                + "}",
            )
        return rows

    if table == "common_friend":
        for i in range(n):
            items = [
                (int(tgt[i, j]), _friend_score(i, int(tgt[i, j]), j))
                for j in range(K_SLOTS)
            ]
            items.sort(key=lambda x: (-x[1], x[0]))
            rows[i] = (
                int(src[i]),
                "{" + ",".join(f'"{t}":{{"score":{s}.0}}' for t, s in items) + "}",
            )
        return rows

    if table == "single_follow":
        for i in range(n):
            items = [
                (int(tgt[i, j]), _follow_elapsed_sec(i, int(tgt[i, j]), j))
                for j in range(K_SLOTS)
            ]
            items.sort(key=lambda x: (-x[1], x[0]))
            rows[i] = (
                int(src[i]),
                "{" + ",".join(f'"{t}":{{"score":{s}.0}}' for t, s in items) + "}",
            )
        return rows

    raise ValueError(f"unknown table: {table}")


def bulk_insert_values(
    conn, table: str, seq_col: str, rows: list[tuple[int, str]], batch_size: int
) -> None:
    sql_prefix = f"INSERT INTO {table} (user_id, {seq_col}) VALUES "
    with conn.cursor() as cur:
        for i in range(0, len(rows), batch_size):
            batch = rows[i : i + batch_size]
            placeholders = ",".join(["(%s,%s)"] * len(batch))
            params = [x for row in batch for x in row]
            cur.execute(sql_prefix + placeholders, params)


def bulk_insert_load_data(conn, table: str, seq_col: str, rows: list[tuple[int, str]]) -> None:
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".tsv", delete=False, newline="\n"
        ) as f:
            tmp_path = f.name
            write = f.write
            for user_id, seq in rows:
                # TSV：JSON 中不含制表符/换行，无需额外转义
                write(f"{user_id}\t{seq}\n")
        with conn.cursor() as cur:
            cur.execute(
                f"""
                LOAD DATA LOCAL INFILE %s
                INTO TABLE {table}
                FIELDS TERMINATED BY '\\t'
                LINES TERMINATED BY '\\n'
                (user_id, {seq_col})
                """,
                (tmp_path,),
            )
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.remove(tmp_path)


def bulk_insert(
    conn, table: str, seq_col: str, rows: list[tuple[int, str]], batch_size: int, mode: str
) -> None:
    with conn.cursor() as cur:
        cur.execute("SET SESSION unique_checks = 0")
        cur.execute("SET SESSION foreign_key_checks = 0")
        # FAT 账号通常无 TRUNCATE(DROP) 权限，用 DELETE 全量刷新
        cur.execute(f"DELETE FROM {table}")
    if mode == "load":
        bulk_insert_load_data(conn, table, seq_col, rows)
    else:
        bulk_insert_values(conn, table, seq_col, rows, batch_size)
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SET SESSION unique_checks = 1")
        cur.execute("SET SESSION foreign_key_checks = 1")


def run_one(
    conn,
    table: str,
    batch_size: int,
    user_arr: np.ndarray,
    dry_run: bool = False,
    insert_mode: str = "values",
    fetch_sec: float = 0.0,
) -> None:
    meta = TABLE_META[table]
    t0 = time.perf_counter()

    src, tgt, uid = build_pairs(user_arr, table)
    t1 = time.perf_counter()

    rows = build_seq_rows(table, src, tgt, uid)
    t2 = time.perf_counter()

    if not dry_run:
        bulk_insert(conn, meta["table"], meta["seq_col"], rows, batch_size, insert_mode)
    t3 = time.perf_counter()

    _log(
        f"[{table}] users={len(rows)}, "
        f"fetch={fetch_sec:.2f}s, pair={t1 - t0:.2f}s, json={t2 - t1:.2f}s, "
        f"insert={t3 - t2:.2f}s, total={fetch_sec + t3 - t0:.2f}s"
        + (" (dry-run)" if dry_run else "")
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="社交召回 mock 数据快速写入")
    parser.add_argument(
        "--table",
        choices=list(TABLE_META) + ["all"],
        default="common_follow",
        help="目标表，all=三张表依次写入",
    )
    parser.add_argument("--batch-size", type=int, default=5000, help="多行 INSERT 批大小")
    parser.add_argument("--dry-run", action="store_true", help="只拉数+造 JSON，不写库")
    parser.add_argument(
        "--config",
        default=DEFAULT_MYSQL_CONF,
        help="MySQL 配置文件路径，默认 sql/mock/mysql/conf.yaml",
    )
    parser.add_argument(
        "--insert-mode",
        choices=("load", "values"),
        default="values",
        help="写入方式：values=多行 INSERT；load=LOAD DATA（需服务端开启 local_infile）",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    mysql_props = load_mysql_props(args.config)
    conn = get_mysql_db_connector(db=mysql_props["database"], local_infile=True, **mysql_props)
    try:
        tables = list(TABLE_META) if args.table == "all" else [args.table]
        t0 = time.perf_counter()
        t_fetch0 = time.perf_counter()
        user_arr = fetch_user_ids(conn)
        fetch_sec = time.perf_counter() - t_fetch0
        _log(f"loaded user_ids: {user_arr.shape[0]}, fetch={fetch_sec:.2f}s")
        for table in tables:
            run_one(
                conn,
                table,
                args.batch_size,
                user_arr,
                dry_run=args.dry_run,
                insert_mode=args.insert_mode,
                fetch_sec=fetch_sec,
            )
        _log(f"done, elapsed={time.perf_counter() - t0:.2f}s")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
