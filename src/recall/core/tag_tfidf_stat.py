# -*- coding: utf-8 -*-
"""
TF-IDF 统计（多值标签 recommended_tags）

- 数据源：MySQL 表 muslim_recommend.ummah_post_feature（通过 sql/*.sql 定义查询）
- 输入字段：recommended_tags（逗号分隔标签）
- 输出：tag -> tfidf（全局聚合后的权重字典），以及 meta 信息

实现说明（Spark ML）：
把每个帖子视为一个 doc；doc 的标签集合为 recommended_tags 去重后的 array<string>。
用 CountVectorizer + IDF 得到每个 doc 的 tfidf 向量，再聚合得到每个 tag 的全局权重：
global_tfidf(tag) = mean_doc(tfidf(tag, doc))（对出现该 tag 的 doc 求均值）

注意：该模块以“类”的形式提供，构造函数接收 spark 实例，便于复用任务里初始化好的 spark。
"""

from __future__ import annotations

import argparse
import json
import os
import os.path as osp
from typing import Dict, Optional, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from pyspark.ml.feature import CountVectorizer, IDF
from pyspark.ml.functions import vector_to_array

from conf.system import PathConfig
from utils import common_util
from utils.mysql_util import get_mysql_db_connector, to_pandas_with_chunks
from spark_util import _init_spark


class TagTfidfStat:
    """
    用 Spark 计算 recommended_tags 的全局 TF-IDF（多值标签）。
    """

    def __init__(self, spark, sql_file: str, chunk_size: int = 5000):
        self.spark = spark
        self.sql_file = sql_file
        self.chunk_size = int(chunk_size)

    @staticmethod
    def _read_sql(sql_file: str) -> str:
        sql_path = osp.join(PathConfig.SQL_DIR, f"{sql_file}.sql")
        with open(sql_path, "r", encoding="utf-8") as f:
            return f.read()

    def load_mysql_tags_pdf(self):
        sql = self._read_sql(self.sql_file)
        common_cfg = common_util.read_yml_as_dict(osp.join(PathConfig.CONF_DIR, "common.yaml"))
        mysql_props = common_cfg.mysql
        conn = get_mysql_db_connector(mysql_props.database, **mysql_props)
        try:
            pdf = to_pandas_with_chunks(sql, conn=conn, chunk_size=int(self.chunk_size))
        finally:
            try:
                conn.close()
            except Exception:
                pass

        if pdf is None or pdf.shape[0] == 0:
            raise SystemExit("empty mysql result")
        if "recommended_tags" not in pdf.columns:
            raise SystemExit(f"missing column recommended_tags, got={list(pdf.columns)}")
        return pdf

    def build_docs_df(self, pdf) -> DataFrame:
        """
        返回 DataFrame: doc_id(string), tags(array<string>)
        - tags：逗号分割、trim、过滤空、每 doc 内去重
        """
        # 用 pandas->spark，避免 MySQL JDBC 依赖；后续可替换为 spark.read.jdbc
        if "id" in pdf.columns:
            pdf2 = pdf[["id", "recommended_tags"]].copy()
            pdf2["id"] = pdf2["id"].astype(str)
        else:
            pdf2 = pdf[["recommended_tags"]].copy()
            pdf2["id"] = [str(i) for i in range(len(pdf2))]
            pdf2 = pdf2[["id", "recommended_tags"]]

        # 注意：部分 Spark 版本对 pandas>=2 的适配不完整（会调用已移除的 iteritems）。
        # 这里转成 records 走非 pandas 转换路径，避免兼容性问题。
        records = pdf2.to_dict("records")
        schema = T.StructType(
            [
                T.StructField("doc_id", T.StringType(), nullable=False),
                T.StructField("recommended_tags", T.StringType(), nullable=True),
            ]
        )
        df = self.spark.createDataFrame(records, schema=schema)
        df = df.withColumnRenamed("id", "doc_id")

        # split + explode + 去重回收为 array
        df_tag = (
            df.select(
                "doc_id",
                F.explode(F.split(F.coalesce(F.col("recommended_tags"), F.lit("")), ",")).alias("tag"),
            )
            .withColumn("tag", F.trim(F.col("tag")))
            .where(F.col("tag") != "")
            .dropDuplicates(["doc_id", "tag"])
        )
        docs = df_tag.groupBy("doc_id").agg(F.collect_list("tag").alias("tags"))
        return docs

    def compute_global_tfidf(self, docs_df: DataFrame) -> Tuple[Dict[str, float], Dict]:
        """
        返回 (tfidf_dict, meta)
        tfidf_dict：tag -> mean_doc(tfidf)
        """
        n_docs = docs_df.select("doc_id").distinct().count()
        if n_docs == 0:
            return {}, {"n_docs": 0, "n_tags": 0}

        # CountVectorizer (默认 TF 为 count)，再 IDF 得到 tfidf
        cv = CountVectorizer(inputCol="tags", outputCol="tf", minDF=1.0)
        cv_model = cv.fit(docs_df)
        featurized = cv_model.transform(docs_df)

        idf = IDF(inputCol="tf", outputCol="tfidf")
        idf_model = idf.fit(featurized)
        res = idf_model.transform(featurized).select("tfidf")

        vocab = cv_model.vocabulary
        vocab_size = len(vocab)
        if vocab_size == 0:
            return {}, {"n_docs": n_docs, "n_tags": 0}

        # 向量转数组，再 pos-explode 得到 (idx, val)，过滤 val>0，然后按 idx 求平均
        arr = res.select(vector_to_array("tfidf").alias("a"))
        exploded = arr.select(F.posexplode("a").alias("idx", "val")).where(F.col("val") > 0)
        agg = exploded.groupBy("idx").agg(F.avg("val").alias("mean_tfidf"))

        # 收集到 driver（tag 数量通常可控；如非常大可改为写 parquet）
        rows = agg.collect()
        out = {vocab[int(r["idx"])]: float(r["mean_tfidf"]) for r in rows}
        meta = {
            "n_docs": int(n_docs),
            "n_tags": int(len(out)),
            "method": "spark_ml.CountVectorizer+IDF, global=mean_doc(tfidf)",
        }
        return out, meta

    def run(self, output: Optional[str] = None) -> str:
        pdf = self.load_mysql_tags_pdf()
        docs = self.build_docs_df(pdf)
        tfidf, meta = self.compute_global_tfidf(docs)

        out_path = output
        if out_path is None:
            os.makedirs(osp.join(PathConfig.DATA_DIR, "middle"), exist_ok=True)
            out_path = osp.join(PathConfig.DATA_DIR, "middle", "tag_tfidf.json")

        payload = {"meta": meta, "tfidf": tfidf}
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True)
        return out_path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sql", type=str, default="ummah_post_feature_recommended_tags_full")
    ap.add_argument("--chunk-size", type=int, default=5000)
    ap.add_argument("--output", type=str, default=None)
    args = ap.parse_args()

    spark = _init_spark()
    stat = TagTfidfStat(spark=spark, sql_file=args.sql, chunk_size=int(args.chunk_size))
    out_path = stat.run(output=args.output)
    print(f"saved: {out_path}")


if __name__ == "__main__":
    main()

