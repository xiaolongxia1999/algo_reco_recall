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


def gen_alarm(metric_path, metrics=[]):
    dt = datetime.datetime.now().strftime('%Y%m%d')
    headers = ('离线召回训练【%s】\n'
                  '日期：%s')
    robot = DingTalkRobot()
    failed_msg = headers % ('失败', dt)
    if not metric_path or not os.path.exists(metric_path):
        return robot.send_text(failed_msg)
    try:
        pdf = pd.read_excel(metric_path)
        pdf1 = pdf[pdf['name'].apply(lambda x: x in metrics)]
        pdf1.rename(columns={'route': '召回名', 'name':'指标', 'metric(%)':'值(%)'}, inplace=True)
        pdf1.reset_index(drop=True, inplace=True)
        metric_msg = pdf1.to_string(header=False, index=False, justify='left', col_space=10)
        succeed_msg = headers % ('成功', dt)
        msg = f'{succeed_msg}\n{metric_msg}'
    except:
        msg = failed_msg
    robot.send_text(msg)
    return msg


# 使用示例
if __name__ == "__main__":

    # path = '/Users/yalla/PycharmProjects/muslim_reco_recall/tmp/contrib/data/recall_als_2507_icf_big_fix_weight_icf_top20_bc.xlsx'
    # gen_alarm(path, metrics=['recall'])

    gen_alarm(None, metrics=['recall'])