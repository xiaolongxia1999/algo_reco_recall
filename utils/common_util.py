# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/7/16 10:23
@Description: 
"""

from ruamel.yaml import YAML
import addict


def read_yml_as_dict(path):
    with open(path, 'r') as f:
        yml = YAML().load(f)
        dic = addict.Addict(yml)
        f.close()
    return dic

