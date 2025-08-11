# -*- coding: utf-8 -*-
"""
@Author:    chengliang
@Time:      2025/8/11 23:40
@Description: 日期
"""
import os
import re

import pandas as pd
from conf.system import PathConfig

def parse_log(path):
    metrics = []
    pattern = r'\[(.*?)\]'
    sign = 'recall partition metrics'

    recall_name = ''
    has_metric = False

    with open(path, 'r', encoding='utf-8') as f:
        for line in f.readlines():
            if sign in line:
                if re.search(pattern, line):
                    recall_name = re.findall(pattern, line)[-1]
                    has_metric = True
            if has_metric:
                items = line.strip().split()
                if len(items) == 2:
                    name, value = items
                    metrics.append((recall_name, name, float(value)))
                else:
                    has_metric = False
                    recall_name = ''
    pdf = pd.DataFrame(metrics, columns=['recall_name', 'name', 'value'])
    pdf.sort_values(by=['recall_name', 'name'], ascending=True, inplace=True)
    return pdf


def merge(path, metric_num, save_path, route_num=3):

    paths =  [os.path.join(path, file) for file in os.listdir(path)]

    data_list = []
    for path in paths:
        iteration = path.split('.')[-1]
        pdf = parse_log(path)
        pdf['iteration'] = iteration
        pdf = pdf[['iteration', 'recall_name', 'name', 'value']]
        if pdf.shape[0] == metric_num * route_num:
            data_list.append(pdf)
            print(f"succeed: {iteration}, metric_num: {pdf.shape[0]}")
        else:
            print(f"failed : {iteration}, metric_num: {pdf.shape[0]}")

    pdf_res = pd.concat(data_list, axis=0)
    # pdf_res.to_csv(save_path, index=False, header=True)
    # print(f"saved to {save_path}")

    print("console output metric:")
    for row in pdf_res.values:
        s = ','.join([str(i) for i in row])
        print(s)


if __name__ == '__main__':

    import sys
    input_dir = sys.argv[1]     # 日志目录,相对路径
    output_path = sys.argv[2]   # 保存路径(csv文件),相对路径
    metric_num = int(sys.argv[3])

    input_path = os.path.join(PathConfig.ROOT_DIR, input_dir)
    output_path = os.path.join(PathConfig.ROOT_DIR, output_path)
    merge(input_path, metric_num, output_path)

    """
    cd /data/chengliang/muslim_reco_recall
    python script/parse_offline_metric.py \
    'log/' \
    'tmp/metric.0812.csv' 
    10
    """