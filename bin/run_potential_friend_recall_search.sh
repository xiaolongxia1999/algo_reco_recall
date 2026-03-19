#!/bin/bash
# 潜在好友 Node2Vec 搜参（Recall@N 评估）：只读 SQL 一次存本地，node2vec 列表搜参，无聚类

set +e

JAVA_HOME=${JAVA_HOME:-/usr/java/jdk1.8.0_181-cloudera}
ROOT_DIR=${ROOT_DIR:-$(cd "$(dirname "$0")/.." && pwd)}
PYSPARK_PYTHON=${PYSPARK_PYTHON:-/data/anaconda3/envs/muslim_recall/bin/python3}

export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export PYSPARK_DRIVER_PYTHON=$PYSPARK_PYTHON
export PYSPARK_EXECUTOR_PYTHON=$PYSPARK_PYTHON

cd "$ROOT_DIR"
mkdir -p "$ROOT_DIR/log/okey/hp"

dt=${dt:-'2026-03-01'}
kinds=${kinds:-'friend'}
data_path=${data_path:-''}
iteration=${iteration:-'potential_friend_recall_search'}

echo "iteration: ${iteration}, dt: ${dt}, kinds: ${kinds}"

if [ -n "$data_path" ]; then
    PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
        src/recall/potential_friend_recall_search.py \
        --iteration "${iteration}" \
        --data_path "${data_path}" \
        --kinds "${kinds}" \
        "$@"
else
    PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
        src/recall/potential_friend_recall_search.py \
        --iteration "${iteration}" \
        --dt "${dt}" \
        --kinds "${kinds}" \
        "$@"
fi
