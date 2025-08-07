# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/8/6 09:45
@Description: 
"""

import requests
import json
import time
import hmac
import hashlib
import base64
import urllib.parse

import os.path as osp
from conf.system import PathConfig
from utils.common_util import read_yml_as_dict


class DingTalkRobot:
    def __init__(self):
        self.access_token = ''
        self.secret = ''
        self.webhook = f"https://oapi.dingtalk.com/robot/send?access_token={access_token}"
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


# 使用示例
if __name__ == "__main__":
    # 替换为你的access_token和secret
    import os.path as osp
    from conf.system import PathConfig
    from utils.common_util import read_yml_as_dict
    access_token = read_yml_as_dict(osp.join(PathConfig.CONF_DIR, 'common.yaml'))['dingding']['access_token']

    robot = DingTalkRobot()

    # # 发送文本告警
    # robot.send_text(
    #     content="【系统告警】\n平均召回量低于10",
    #     at_mobiles=[]  # 要@的手机号
    # )

    msg = f"""
    ### 召回结果告警
    类型：平均召回量/用户
    当前值： 10
    告警条件：<= 10
    时间：{time.strftime("%Y-%m-%d %H:%M:%S")}
    """
    # 发送Markdown格式告警
    robot.send_markdown(
        title="测试召回告警",
        text=msg,
        at_mobiles=["13261488051"]
    )