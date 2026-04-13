# -*- coding: utf-8 -*-
"""
召回落盘后处理：按评估 label 剔除用户已观看（label_list）中的物品，再截断长度。
离线指标应在覆盖前基于「完整召回」计算；本模块用于覆盖 parquet 供线上 / Doris。

若结果中尚无 ``recalled`` 列，会在剔除前用当前 ``post_list`` 拷贝出一列 ``recalled``（与 ucf/icf
刚算出的原始召回一致）；再对 ``post_list`` 做剔除与截断。``recalled`` 仅作评估侧中间列，**不要**写入
``save.output_cols`` / Doris；合并入库只保留业务表所需列（如 ``post_list`` 等）。
"""
import json
import os.path as osp
import shutil
import uuid
from typing import Optional

from pyspark.sql import functions as F
from pyspark.sql import types as T

from lib import log
from utils.common_util import compress_to_gzip_base64, decompress_from_gzip_base64


def online_served_recall_list_size_udf(output_limit: Optional[int]):
    """
    与线上一致：在有序 recall_list（按分数降序）上剔除 label_list 中物品后，再最多保留 output_limit 条，返回条数。
    ``output_limit`` 为 None 或 <=0 时仅剔除、不截断（用于未配置 top_n 的兜底）。
    """

    cap = 0 if output_limit is None or output_limit <= 0 else int(output_limit)

    @F.udf(returnType=T.IntegerType())
    def _f(recall_arr, label_arr):
        if not recall_arr:
            return 0
        label_set = {str(x) for x in (label_arr or []) if x is not None}
        filtered = [x for x in recall_arr if str(x) not in label_set]
        if cap > 0:
            filtered = filtered[:cap]
        return len(filtered)

    return _f


def _filter_post_list_udf(output_limit: int):
    """post_list(gzip+json dict) + label_list(array) -> 去除 label 内 item 后按分降序取前 output_limit 条，再 gzip+json。"""

    @F.udf(returnType=T.StringType())
    def _f(post_list_b64, label_arr):
        if not post_list_b64:
            return None
        try:
            d = json.loads(decompress_from_gzip_base64(post_list_b64))
        except Exception:
            return post_list_b64
        if not isinstance(d, dict):
            return post_list_b64
        ordered = sorted(d.items(), key=lambda x: float(x[1]) if x[1] is not None else 0.0, reverse=True)
        if label_arr:
            bad = {str(x) for x in label_arr if x is not None}
            ordered = [(str(a), b) for a, b in ordered if str(a) not in bad]
        ordered = ordered[: int(output_limit)]
        m = {k: round(float(v), 2) for k, v in ordered}
        return compress_to_gzip_base64(json.dumps(m, ensure_ascii=False))

    return _f


def spark_df_exclude_labels_then_truncate(df_recall, label_df, user_col: str, output_limit: int, post_list_col: str = 'post_list'):
    """
    :param df_recall: 含 user_col、post_list 等列；可无 ``recalled``（将用剔除前的 post_list 填充）
    :param label_df: user_col + label_list
    """
    if 'recalled' not in df_recall.columns:
        df_recall = df_recall.withColumn('recalled', F.col(post_list_col))
    joined = df_recall.join(
        label_df.select(user_col, 'label_list'),
        on=user_col,
        how='left',
    )
    udf_f = _filter_post_list_udf(output_limit)
    out = joined.withColumn(post_list_col, udf_f(F.col(post_list_col), F.col('label_list'))).drop('label_list')
    return out


def overwrite_recall_parquet_exclude_labels_then_truncate(
    spark,
    recall_path: str,
    label_df,
    user_col: str,
    output_limit: int,
    post_list_col: str = 'post_list',
    write_partitions: Optional[int] = None,
):
    """
    读取 recall_path，剔除 label 后截断，覆盖写回原路径。

    先写入同级临时目录再 ``shutil.move`` 替换，避免对同一路径 ``overwrite`` 删掉
    ``part-*`` 时，其它尚未结束的 Spark 任务仍引用旧文件列表导致 FileNotFoundException。

    :param write_partitions: 写入前 ``repartition`` 分区数，>0 时生效；用于大 ``post_list``/``recalled``
        列写 Parquet 时降低单 task JVM 堆占用（缓解 ``Java heap space``）。
    """
    recall_path = osp.abspath(recall_path)
    recall_df = spark.read.parquet(recall_path)
    out = spark_df_exclude_labels_then_truncate(recall_df, label_df, user_col, output_limit, post_list_col)
    if write_partitions is not None and int(write_partitions) > 0:
        n = int(write_partitions)
        log.logger.info(f'recall overwrite: repartition({n}) before parquet write')
        out = out.repartition(n)
    tmp_path = f'{recall_path}_tmp_replace_{uuid.uuid4().hex[:12]}'
    try:
        out.write.mode('overwrite').option('compression', 'zstd').parquet(tmp_path)
        if not osp.isdir(tmp_path):
            raise RuntimeError(f'temp parquet dir missing after write: {tmp_path}')
        if osp.isdir(recall_path):
            shutil.rmtree(recall_path)
        shutil.move(tmp_path, recall_path)
    except Exception:
        if osp.isdir(tmp_path):
            shutil.rmtree(tmp_path, ignore_errors=True)
        raise
    log.logger.info(
        f'recall parquet overwritten after label-exclude+truncate: path={recall_path}, '
        f'output_limit={output_limit}'
    )
