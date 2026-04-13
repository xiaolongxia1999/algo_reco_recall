# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/8/6 09:45
@Description: 
"""

import os
import os.path as osp
import datetime
import requests
import json
import time
import hmac
import hashlib
import base64
import urllib.parse

import pandas as pd
from conf.system import PathConfig
from utils.common_util import read_yml_as_dict


class DingTalkRobot:

    def __init__(self):
        cfg = read_yml_as_dict(osp.join(PathConfig.CONF_DIR, 'common.yaml'))
        self.access_token = cfg.dingding.access_token
        self.secret = cfg.dingding.secret
        self.webhook = f"https://oapi.dingtalk.com/robot/send?access_token={self.access_token}"
        self.get_access_token()

    def get_access_token(self):
        cfg = read_yml_as_dict(osp.join(PathConfig.CONF_DIR, 'common.yaml')).dingding
        access_token = cfg.access_token
        secret = cfg.secret
        self.access_token = access_token
        self.secret = secret

    def _get_sign(self):
        timestamp = str(round(time.time() * 1000))
        secret_enc = self.secret.encode('utf-8')
        string_to_sign = f"{timestamp}\n{self.secret}"
        string_to_sign_enc = string_to_sign.encode('utf-8')
        hmac_code = hmac.new(secret_enc, string_to_sign_enc, digestmod=hashlib.sha256).digest()
        sign = urllib.parse.quote_plus(base64.b64encode(hmac_code))
        return timestamp, sign

    def send_text(self, content, at_mobiles=None, is_at_all=False):
        """发送文本消息"""
        timestamp, sign = self._get_sign()
        url = f"{self.webhook}&timestamp={timestamp}&sign={sign}"
        headers = {'Content-Type': 'application/json'}
        data = {
            "msgtype": "text",
            "text": {
                "content": content
            },
            "at": {
                "atMobiles": at_mobiles or [],
                "isAtAll": is_at_all
            }
        }
        response = requests.post(url, headers=headers, data=json.dumps(data))
        return response.json()

    def send_markdown(self, title, text, at_mobiles=None, is_at_all=False):
        """发送Markdown消息"""
        timestamp, sign = self._get_sign()
        url = f"{self.webhook}&timestamp={timestamp}&sign={sign}"
        headers = {'Content-Type': 'application/json'}
        data = {
            "msgtype": "markdown",
            "markdown": {
                "title": title,
                "text": text
            },
            "at": {
                "atMobiles": at_mobiles or [],
                "isAtAll": is_at_all
            }
        }
        response = requests.post(url, headers=headers, data=json.dumps(data))
        return response.json()


USER_EFFECTIVE_METRIC_NAME = '生效用户数'
# 与 dwell_offline_evaluate / split_als 评估 xlsx 中追加行 name 一致：去 label 历史物品并按 top_n/limit 截断后的平均条数
AVG_RECALL_ITEM_COUNT_NAME = '平均召回物品数'


def _md_escape_cell(val):
    """Markdown 表格单元格内避免破坏表格的竖线。"""
    s = str(val).replace('\n', ' ').replace('|', '｜')
    return s.strip()


def markdown_table_left_aligned(headers, rows):
    """
    生成 GFM 风格表格；分隔行用 :--- 表示各列左对齐（钉钉 Markdown 可识别）。
    headers: 列名列表；rows: 与列顺序一致的二维列表。
    """
    if not headers:
        return ''
    head = '| ' + ' | '.join(_md_escape_cell(h) for h in headers) + ' |'
    sep = '| ' + ' | '.join([':---'] * len(headers)) + ' |'
    body_lines = []
    for row in rows:
        cells = list(row) + [''] * (len(headers) - len(row))
        cells = cells[: len(headers)]
        body_lines.append('| ' + ' | '.join(_md_escape_cell(c) for c in cells) + ' |')
    return '\n'.join([head, sep] + body_lines)


def _config_name_line(iteration):
    """biz_conf 下配置目录名，如 recall_als_2507；为空则返回空串。"""
    if iteration is None:
        return ''
    s = str(iteration).strip()
    return f'配置名：{s}' if s else ''


def gen_doris_stream_load_preflight_alarm(
    iteration,
    dt,
    ok,
    row_cnt=None,
    target_table='',
    err_msg=None,
    elapsed_minutes=None,
):
    """
    Doris stream load 完成后、离线评估开始前的即时钉钉。
    Markdown 表格风格与 ``gen_alarm``（召回率 / 平均召回物品数表）一致。

    :param elapsed_minutes: 任务开始至 load_and_save 完成耗时（分钟）；未传则表格显示为 ``-``。
    """
    robot = DingTalkRobot()
    dt_s = datetime.datetime.now().strftime('%Y%m%d')
    cfg_line = _config_name_line(iteration)
    head_line = '### 离线召回训练【Doris 入库】（评估前）'
    date_line = f'通知日期：{dt_s}'
    task_dt = f'任务 dt：{dt}' if dt is not None else ''
    parts = [head_line, date_line]
    if task_dt:
        parts.append(task_dt)
    if cfg_line:
        parts.append(cfg_line)

    status = '成功' if ok else '失败'
    rows_txt = '-' if row_cnt is None else str(int(row_cnt))
    tbl = str(target_table or '-')
    note = '-' if ok else _md_escape_cell((err_msg or '')[:800] or '未知错误')
    if elapsed_minutes is None:
        elapsed_txt = '-'
    else:
        try:
            elapsed_txt = f'{float(elapsed_minutes):.2f}'
        except (TypeError, ValueError):
            elapsed_txt = '-'
    md_headers = ['序号', '阶段', '目标表', '状态', '入库条数', '耗时(min)', '备注']
    md_rows = [['1', 'Doris Stream Load', tbl, status, rows_txt, elapsed_txt, note]]
    table_md = markdown_table_left_aligned(md_headers, md_rows)
    parts.extend(['', table_md])
    msg = '\n'.join(parts)
    robot.send_markdown(title='Doris 入库（评估前）', text=msg)
    return msg


def gen_alarm(metric_path, metrics=None, iteration=None):
    if metrics is None:
        metrics = []
    dt = datetime.datetime.now().strftime('%Y%m%d')
    headers = ('离线召回训练【%s】\n'
                  '日期：%s')
    robot = DingTalkRobot()
    cfg_line = _config_name_line(iteration)
    failed_msg = headers % ('失败', dt)
    if cfg_line:
        failed_msg = failed_msg + '\n' + cfg_line
    if not metric_path or not os.path.exists(metric_path):
        return robot.send_text(failed_msg)
    try:
        pdf = pd.read_excel(metric_path)
        pdf_metric = pdf[pdf['name'].apply(lambda x: x in metrics)].copy()
        pdf_metric = pdf_metric.sort_values('route', ascending=True)
        pdf_users = pdf[pdf['name'] == USER_EFFECTIVE_METRIC_NAME]
        user_by_route = dict(zip(pdf_users['route'].astype(str), pdf_users['metric(%)'].astype(str)))
        pdf_avg_n = pdf[pdf['name'] == AVG_RECALL_ITEM_COUNT_NAME]
        avg_items_by_route = dict(zip(pdf_avg_n['route'].astype(str), pdf_avg_n['metric(%)'].astype(str)))

        md_headers = ['序号', '召回名称', '召回率', '平均召回物品数', '用户数']
        md_rows = []
        for i, (_, row) in enumerate(pdf_metric.iterrows(), start=1):
            r = str(row['route'])
            md_rows.append(
                [i, r, str(row['metric(%)']), avg_items_by_route.get(r, '-'), user_by_route.get(r, '-')]
            )
        table_md = markdown_table_left_aligned(md_headers, md_rows)
        succeed_msg = headers % ('成功', dt)
        head_line, date_line = succeed_msg.split('\n', 1)
        parts = [f'### {head_line}', date_line]
        if cfg_line:
            parts.append(cfg_line)
        parts.extend(['', table_md])
        msg = '\n'.join(parts)
        robot.send_markdown(title='离线召回训练', text=msg)
        return msg
    except Exception:
        msg = failed_msg
        robot.send_text(msg)
        return msg


# 使用示例
if __name__ == "__main__":

    # path = '/Users/yalla/PycharmProjects/muslim_reco_recall/tmp/contrib/data/recall_als_2507_icf_big_fix_weight_icf_top20_bc.xlsx'
    # gen_alarm(path, metrics=['recall'])

    gen_alarm(None, metrics=['recall'], iteration='recall_als_2507')