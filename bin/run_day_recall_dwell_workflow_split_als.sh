#!/usr/bin/env bash
# 与 run_day_recall_dwell_workflow.sh 相同环境约定；跑 UCF/ICF 分套 ALS 的 dwell 召回
# 用法: bash bin/run_day_recall_dwell_workflow_split_als.sh <iteration> [dt]

export JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

ROOT_DIR=${HOME}/algo_reco_recall
cd "$ROOT_DIR" || exit 1

iteration=$1
dt=$2
if [ -z "$dt" ]; then
  dt=$(date +"%Y-%m-%d")
fi

echo "iteration=${iteration} dt=${dt}"

LOG_FILE=$ROOT_DIR/log/daily/dwell_split_train_${dt}.log
mkdir -p "$(dirname "$LOG_FILE")"
echo "log_file is: ${LOG_FILE}"

export PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
  src/recall/day_recall_dwell_workflow_split_als.py \
  --iteration "${iteration}" \
  --dt "${dt}" \
  >> "$LOG_FILE" 2>&1

echo "done, log: $LOG_FILE"
