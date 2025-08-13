# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/28 11:10
@Description: 
"""

import datetime


def date_minus(dt, days, fmt='%Y-%m-%d'):
    dt_before = datetime.datetime.strptime(dt, fmt) - datetime.timedelta(days=days)
    return dt_before.strftime(fmt)


def current_time(fmt='%Y%m%d%H%M%S'):
    return datetime.datetime.now().strftime(fmt)
