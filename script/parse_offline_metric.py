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


def is_digit(s):
    return re.search('\d+\.\d+', s) is not None


def parse_log(path):
    metrics = []
    pattern = r'\[(.*?)\]'
    sign = 'recall partition metrics'

    recall_name = ''
    has_metric = False

    idx = 0
    with open(path, 'r', encoding='utf-8') as f:
        for line in f.readlines():
            if sign in line:
                if re.search(pattern, line):
                    recall_name = re.findall(pattern, line)[-1]
                    has_metric = True
                    idx = 0
            else:
                if has_metric:
                    idx += 1
                    if idx > 1:
                        items = line.strip().split()
                        if len(items) == 2:
                            name, value = items
                            if is_digit(value):
                                metrics.append((recall_name, name, float(value)))
                        elif len(items) == 4:
                            name, recall_name, name, value = items
                            if is_digit(value):
                                metrics.append((recall_name, name, float(value)))
                        else:
                            has_metric = False
                            recall_name = ''
    pdf = pd.DataFrame(metrics, columns=['recall_name', 'name', 'value'])
    pdf.sort_values(by=['recall_name', 'name'], ascending=True, inplace=True)
    return pdf


def merge(path, output_path, metric_num, route_num=3):

    paths =  [os.path.join(path, file) for file in os.listdir(path) if file!='.init']
    paths = [i for i in paths if os.path.isfile(i)]

    data_list = []
    for path in paths:
        iteration = os.path.basename(path).split('.')[0]
        try:
            pdf = parse_log(path)
            pdf['iteration'] = iteration
            pdf = pdf[['iteration', 'recall_name', 'name', 'value']]
            if pdf.shape[0] == metric_num * route_num:
                data_list.append(pdf)
                print(f"succeed: {iteration}, metric_num: {pdf.shape[0]}")
            else:
                print(f"failed : {iteration}, metric_num: {pdf.shape[0]}, path: {path}")
        except:
            print(f"parse log error: {path}")

    pdf_res = pd.concat(data_list, axis=0)

    print("console output metric:")
    print(','.join(pdf_res.columns.tolist()))   # headers
    for row in pdf_res.values:
        s = ','.join([str(i) for i in row])
        print(s)

    pdf_res.to_csv(output_path, index=False)
    print(f"done! save path: {output_path}")

if __name__ == '__main__':

    import sys
    input_dir = sys.argv[1]     # 日志目录,相对路径
    output_path = sys.argv[2]   # 保存路径(csv文件),相对路径
    metric_num = int(sys.argv[3])

    # input_dir = 'log/bc'     # 日志目录,相对路径
    # # output_path = 'tmp/metric.0812.csv'   # 保存路径(csv文件),相对路径
    # output_path = 'tmp/metric.0814.bc.csv'   # 保存路径(csv文件),相对路径
    # metric_num = 11

    route_num = 3

    input_path = os.path.join(PathConfig.ROOT_DIR, input_dir)
    output_path = os.path.join(PathConfig.ROOT_DIR, output_path)
    merge(input_path, output_path, metric_num, route_num=route_num)

    """
    
    conda activate muslim_recall
    cd /data/chengliang/muslim_reco_recall
    PYTHONPATH=. python script/parse_offline_metric.py 'log/bc' 'tmp/metric.0814.bc.csv' 11
    
    """