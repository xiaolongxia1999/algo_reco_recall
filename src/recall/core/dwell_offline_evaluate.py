# -*- coding: utf-8 -*-
"""
离线 dwell 召回评估：与 day_recall_dwell_workflow_split_als.evaluate 指标一致，
抽成模块供「仅评估」任务与训练工作流复用。
"""
import json
import os
import os.path as osp

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from conf.system import PathConfig
from lib import log
from recall.core import metric
from recall.core.recall_postprocess import online_served_recall_list_size_udf
from utils import date_util
from utils.alarm_util import AVG_RECALL_ITEM_COUNT_NAME
from utils.common_util import decompress_from_gzip_base64


def _cfg_get(d, key, default=None):
    if d is None:
        return default
    if hasattr(d, 'get'):
        return d.get(key, default)
    return default


def build_label_df_from_aggregated(df_agg, dt, eval_label_cfg, data_input_cols):
    """
    df_agg: 含 sample_dt、按日聚合的 dwell（与 split_als 原始样本语义一致）
    eval_label_cfg: label_days, label_min_dwell_seconds；可选 require_page_visit
    """
    user_col = data_input_cols.user_col
    item_col = data_input_cols.item_col
    dwell_col = data_input_cols.dwell_col
    label_days = int(eval_label_cfg.label_days)
    label_min_sec = float(eval_label_cfg.label_min_dwell_seconds)
    min_s = int(label_min_sec)

    start = date_util.date_minus(dt, label_days, fmt='%Y-%m-%d')
    end = date_util.date_minus(dt, 1, fmt='%Y-%m-%d')

    cond = (
        (F.col('sample_dt') >= F.lit(start))
        & (F.col('sample_dt') <= F.lit(end))
        & (F.col(dwell_col) >= F.lit(min_s))
    )
    # 默认与 split_als 一致：存在 page_visit_cnt 时要求 > 0；evaluate.label.require_page_visit: false 可关闭
    if 'page_visit_cnt' in df_agg.columns and bool(_cfg_get(eval_label_cfg, 'require_page_visit', True)):
        cond = cond & (F.col('page_visit_cnt') > 0)

    time_col = 'event_time' if 'event_time' in df_agg.columns else 'sample_dt'
    label_df = df_agg.where(cond).select(user_col, item_col, time_col)

    w = Window.partitionBy(user_col, item_col).orderBy(F.col(time_col).desc())
    label_df = label_df.withColumn('rn', F.row_number().over(w)).where('rn=1').drop('rn')
    label_df = (
        label_df.groupby(user_col)
        .agg(
            F.sort_array(
                F.collect_list(F.struct(F.col(time_col).alias('ts'), F.col(item_col).alias('item'))),
                asc=False,
            ).alias('arr')
        )
        .withColumn('label_list', F.expr('transform(arr, x -> x.item)'))
        .select(user_col, 'label_list')
    )
    return label_df


def build_user_history_struct_df(df_events_filtered, data_cols_eval, history_struct=None):
    """
    df_events_filtered: 已按阈值筛选后的明细行
    data_cols_eval: user_col, item_col, time_col, event_dwell_col
    history_struct: 可选，struct 内字段名；默认 event_time / item_id / dwell_seconds
    """
    user_col = data_cols_eval.user_col
    item_col = data_cols_eval.item_col
    time_col = data_cols_eval.time_col
    dwell_col = data_cols_eval.event_dwell_col

    ev = _cfg_get(history_struct, 'event_time_alias', 'event_time')
    it = _cfg_get(history_struct, 'item_alias', 'item_id')
    dw = _cfg_get(history_struct, 'dwell_alias', 'dwell_seconds')

    struct_expr = F.struct(
        F.col(time_col).alias(ev),
        F.col(item_col).alias(it),
        F.col(dwell_col).cast('double').alias(dw),
    )
    return df_events_filtered.groupBy(user_col).agg(
        F.sort_array(F.collect_list(struct_expr), asc=True).alias('user_history_items')
    )


def aggregate_events_to_daily(df_events, user_col, item_col, dwell_col_event):
    """明细 -> 与 split_als SQL 样本一致的按日 user-item 聚合，供 label 与命中 dwell 指标。"""
    return df_events.groupBy(user_col, item_col, 'sample_dt').agg(
        F.sum(F.col(dwell_col_event).cast('double')).alias('total_dwell_s'),
        F.count(F.lit(1)).alias('page_visit_cnt'),
        F.max(F.col('event_time')).alias('event_time'),
    )


def run_offline_dwell_evaluate(
    spark,
    iteration,
    dt,
    cfg_data_input_cols,
    eval_metrics_cfg,
    label_df,
    predictions_df,
    prediction_col,
    route_name,
    df_raw_for_label,
    online_list_limit=None,
):
    """
    与 DwellRecallWorkflowSplitAls.evaluate 相同指标与落盘风格。

    :param label_df: user_col + label_list（array<string>）
    :param predictions_df: user_col + 预测物品序列列 ``prediction_col``（array<string>，有序）
    :param prediction_col: 预测列名，如 ``predictions``
    :param df_raw_for_label: 可选 user+item 粒度聚合 dwell，用于命中播放时长类指标
    :param online_list_limit: 与线上一致，剔除 label 后截断长度（如 save.top_n / route.limit）；None 则只剔除不截断
    """
    user_col = cfg_data_input_cols.user_col
    item_col = cfg_data_input_cols.item_col
    dwell_col = cfg_data_input_cols.dwell_col
    top_ks = list(eval_metrics_cfg.top_ks)

    joined = label_df.join(
        predictions_df.select(user_col, F.col(prediction_col).alias('recall_list')),
        on=user_col,
        how='inner',
    )

    # 覆盖率：两表在评估用户上的物品全集 = label ∪ pred 的去重 item，分母为全集大小，分子为预测侧去重 item 数
    label_items_df = (
        joined.select(F.explode_outer(F.col('label_list')).alias(item_col))
        .where(F.col(item_col).isNotNull())
        .distinct()
    )
    pred_items_df = (
        joined.select(F.explode_outer(F.col('recall_list')).alias(item_col))
        .where(F.col(item_col).isNotNull())
        .distinct()
    )
    universe_df = label_items_df.union(pred_items_df).distinct()
    sample_item_cnt = universe_df.count()
    pred_in_universe_cnt = pred_items_df.join(universe_df, on=item_col, how='inner').count()
    coverage = float(pred_in_universe_cnt / sample_item_cnt) if sample_item_cnt > 0 else 0.0

    pred_item_counts = (
        joined.select(F.explode_outer(F.col('recall_list')).alias('item'))
        .where(F.col('item').isNotNull())
        .groupBy('item')
        .count()
    )
    pred_unique_cnt = pred_item_counts.count()
    total_preds = pred_item_counts.agg(F.sum(F.col('count')).alias('total')).collect()[0]['total']
    if total_preds is None or total_preds == 0:
        shannon_entropy_raw = 0.0
        shannon_entropy_norm_pct = 0.0
    else:
        pred_item_counts = pred_item_counts.withColumn('p', F.col('count') / F.lit(float(total_preds))).withColumn(
            'entropy_term', -F.col('p') * F.log(F.col('p'))
        )
        shannon_entropy_raw = pred_item_counts.agg(F.sum(F.col('entropy_term')).alias('entropy')).collect()[0]['entropy']
        import math

        if pred_unique_cnt is None or pred_unique_cnt <= 1 or shannon_entropy_raw is None:
            shannon_entropy_norm_pct = 0.0
        else:
            shannon_entropy_norm = float(shannon_entropy_raw) / math.log(float(pred_unique_cnt))
            shannon_entropy_norm_pct = shannon_entropy_norm * 100.0

    avg_hit_playtime = None
    total_hit_playtime = None
    avg_hit_count_per_user = None
    try:
        if df_raw_for_label is not None:
            label_items = (
                joined.select(F.col(user_col), F.explode_outer(F.col('label_list')).alias(item_col))
                .where(F.col(item_col).isNotNull())
                .dropDuplicates([user_col, item_col])
            )
            label_dwell = df_raw_for_label.select(
                F.col(user_col), F.col(item_col), F.col(dwell_col).alias('label_dwell')
            )
            label_items_dwell = label_items.join(label_dwell, on=[user_col, item_col], how='inner')
            pred_items = (
                joined.select(F.col(user_col), F.explode_outer(F.col('recall_list')).alias(item_col))
                .where(F.col(item_col).isNotNull())
                .dropDuplicates([user_col, item_col])
            )
            hit_items = pred_items.join(label_items_dwell, on=[user_col, item_col], how='inner').select(
                user_col, 'label_dwell'
            )
            eval_users = joined.select(user_col).distinct()
            user_hit_dwell = hit_items.groupBy(user_col).agg(F.sum(F.col('label_dwell')).alias('hit_total_dwell'))
            user_hit_dwell = eval_users.join(user_hit_dwell, on=user_col, how='left').withColumn(
                'hit_total_dwell', F.coalesce(F.col('hit_total_dwell'), F.lit(0.0))
            )
            tot_row = user_hit_dwell.agg(F.avg(F.col('hit_total_dwell')).alias('avg_hit_total_dwell')).collect()[0]
            total_hit_playtime = (
                float(tot_row['avg_hit_total_dwell'])
                if tot_row and tot_row['avg_hit_total_dwell'] is not None
                else 0.0
            )

            hit_cnt_by_user = hit_items.groupBy(user_col).agg(F.count(F.lit(1)).alias('n_hit'))
            user_hit_cnt = eval_users.join(hit_cnt_by_user, on=user_col, how='left').withColumn(
                'n_hit', F.coalesce(F.col('n_hit'), F.lit(0))
            )
            avg_cnt_row = user_hit_cnt.agg(F.avg(F.col('n_hit')).alias('avg_n')).collect()[0]
            avg_hit_count_per_user = (
                float(avg_cnt_row['avg_n']) if avg_cnt_row and avg_cnt_row['avg_n'] is not None else 0.0
            )

            hit_user_avg = hit_items.groupBy(user_col).agg(F.avg(F.col('label_dwell')).alias('A_user'))
            avg_row = hit_user_avg.agg(F.avg(F.col('A_user')).alias('avgA')).collect()[0]
            avg_hit_playtime = float(avg_row['avgA']) if avg_row and avg_row['avgA'] is not None else 0.0
    except Exception as e:
        log.logger.warning(f'hit dwell/count metrics compute failed: {e}')

    # 平均「线上实际推送」条数：与 recall_postprocess 一致（去 label 内历史物品后再截断 online_list_limit）
    avg_recall_item_count = 0.0
    try:
        _sz_udf = online_served_recall_list_size_udf(online_list_limit)
        _arc = (
            joined.withColumn('_online_n', _sz_udf(F.col('recall_list'), F.col('label_list')))
            .agg(F.avg(F.col('_online_n')).alias('_avg_rc'))
            .collect()[0]
        )
        if _arc is not None and _arc['_avg_rc'] is not None:
            avg_recall_item_count = float(_arc['_avg_rc'])
    except Exception as e:
        log.logger.warning(f'avg online-served recall item count failed: {e}')

    summary = metric.summary(joined, truth_col='label_list', prediction_col='recall_list', ndcg_k=None, top_ks=top_ks)
    summary['route'] = route_name
    summary['name'] = summary.index
    summary = summary[['route', 'name', 'metric(%)']]

    try:
        summary = pd.concat(
            [
                summary,
                pd.DataFrame(
                    [
                        {'route': route_name, 'name': 'coverage', 'metric(%)': f'{coverage * 100:.2f}'},
                        {'route': route_name, 'name': 'shannon_entropy', 'metric(%)': f'{float(shannon_entropy_norm_pct):.2f}'},
                        {
                            'route': route_name,
                            'name': 'avg_hit_playtime_s',
                            'metric(%)': f'{float(avg_hit_playtime):.4f}' if avg_hit_playtime is not None else 'NA',
                        },
                        {
                            'route': route_name,
                            'name': 'total_hit_playtime_s',
                            'metric(%)': f'{float(total_hit_playtime):.4f}' if total_hit_playtime is not None else 'NA',
                        },
                        {
                            'route': route_name,
                            'name': 'avg_hit_count_per_user',
                            'metric(%)': f'{float(avg_hit_count_per_user):.4f}'
                            if avg_hit_count_per_user is not None
                            else 'NA',
                        },
                        {
                            'route': route_name,
                            'name': AVG_RECALL_ITEM_COUNT_NAME,
                            'metric(%)': f'{avg_recall_item_count:.4f}',
                        },
                    ]
                ),
            ],
            axis=0,
            ignore_index=True,
        )
    except Exception as e:
        log.logger.warning(f'append coverage/shannon_entropy failed: {e}')
    log.logger.info('offline metrics:')
    log.logger.info(summary)

    os.makedirs(osp.join(PathConfig.DATA_DIR, 'middle', 'metric'), exist_ok=True)
    p = osp.join(
        PathConfig.DATA_DIR, 'middle', 'metric', f'{date_util.current_time()}.{iteration}.{route_name}.dwell_eval.xlsx'
    )
    summary.to_excel(p, index=False)
    log.logger.info(f'save metrics: {p}')
    return p, summary
