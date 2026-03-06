#!/bin/bash
# 单独运行 3 路 embedding 可视化（需先跑完 workflow 生成 embedding，且 remove_persist 未执行）
# 若 workflow 已完整跑完，vectors 已被删除，则需重新跑 workflow
# 用法: bash bin/run_embedding_viz.sh recall_als_2603_base_als

ITERATION=${1:-recall_als_2603_base_als}
BIZ_NAME=okey

# 兼容本地/生产环境
if [ -d "/Users/yalla/PycharmProjects/algo_reco_recall" ]; then
    ROOT_DIR=/Users/yalla/PycharmProjects/algo_reco_recall
    PYSPARK_PYTHON=/Users/yalla/miniconda3/envs/algo_recall/bin/python3
else
    ROOT_DIR=/data/chengliang/algo_reco_recall
    PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
fi

cd $ROOT_DIR
PYTHONPATH=.:src $PYSPARK_PYTHON -c "
from recall.core.embedding_viz import visualize_embeddings
from conf.system import PathConfig
import os

biz = '$BIZ_NAME'
it = '$ITERATION'
base = os.path.join(PathConfig.DATA_DIR, biz, 'middle', 'vectors')

configs = [
    ('ucf', os.path.join(base, 'user_vec'), 'userid'),
    ('icf', os.path.join(base, 'item_vec'), 'roomid'),
    ('node2vec', os.path.join(base, 'item_vec_node2vec'), 'roomid'),
]

for name, path, id_col in configs:
    if os.path.exists(path):
        out = visualize_embeddings(path, id_col=id_col, feature_col='features', biz_name=biz, iteration=it, output_name=name, seed=1024)
        if out:
            out_path, sil_score = out
            print(f'[OK] {name}: {out_path}, 轮廓系数={sil_score:.4f}')
        else:
            print(f'[SKIP] {name}: viz returned None')
    else:
        print(f'[SKIP] {name}: path not exist: {path}')
"
