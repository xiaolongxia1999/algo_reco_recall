# -*- coding: utf-8 -*-
"""
ALS 评分矩阵：在 user-item 聚合得到 total_dwell_s 后，将原始时长转为最终 rating 的 Spark 列表达式。
通过配置 als.matrix.rating_preprocess 指定函数名；未配置则 rating = total_dwell_s。
"""
from __future__ import annotations

from typing import Callable, Dict, Optional

from pyspark.sql import Column
from pyspark.sql import functions as F


class MatrixRatingPreprocessor:
    """
    注册多种「total_dwell_s → rating」变换，按函数名选用。
    各静态方法入参为聚合后的时长列名（默认 total_dwell_s），返回 Spark Column。
    """

    _registry: Dict[str, Callable[[str], Column]] = {}

    @classmethod
    def register(cls, name: str):
        def _wrap(fn: Callable[[str], Column]):
            cls._registry[name] = fn
            return fn

        return _wrap

    @classmethod
    def apply(cls, fn_name: Optional[str], total_dwell_col: str = 'total_dwell_s') -> Column:
        if fn_name is None or (isinstance(fn_name, str) and not fn_name.strip()):
            return F.col(total_dwell_col)
        key = str(fn_name).strip()
        fn = cls._registry.get(key)
        if fn is None:
            known = sorted(cls._registry.keys())
            raise ValueError(f'unknown als.matrix.rating_preprocess={key!r}, known={known}')
        return fn(total_dwell_col)

    @classmethod
    def registered_names(cls):
        return sorted(cls._registry.keys())


@MatrixRatingPreprocessor.register('log_cap_180')
def _log_cap_180(total_dwell_col: str) -> Column:
    """
    score = 1 + ln(1 + max(total_dwell_s, 180))，时长单位与 total_dwell_s 一致（秒）。
    """
    d = F.coalesce(F.col(total_dwell_col).cast('double'), F.lit(0.0))
    capped = F.greatest(d, F.lit(180.0))
    return F.lit(1.0) + F.log(F.lit(1.0) + capped)
