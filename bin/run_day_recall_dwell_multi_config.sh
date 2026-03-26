#!/bin/bash
#
# 串行执行多个 recall_dwell 配置（不同 iteration），每个配置写自己的日志文件。
#
# 使用方式：
# 1) 直接编辑脚本里的 iterations 数组
# 2) 或传入 dt + iterations：
#    bash bin/run_day_recall_dwell_multi_config.sh 2026-03-01 iter1 iter2 iter3

set +e

JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

ROOT_DIR=${HOME}/algo_reco_recall
cd $ROOT_DIR

# 可选：固定分支（如果你们依赖特定代码版本）
# git checkout dev-muslim

# dt=${1:-$(date +"%Y-%m-%d")}
# shift || true

dt="2026-03-20"

PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
export PYSPARK_PYTHON

PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src

mkdir -p "$ROOT_DIR/log/daily"

if [ "$#" -ge 1 ]; then
  iterations=("$@")
else
  # 默认 iterations（可在此处按需修改）
  iterations=(
  # "recall_dwell_als_2603_ft_bigp2"
  # "recall_dwell_als_2603_ft_bigp2_icf_50x2"
  # "recall_dwell_als_2603_ft_bigp2_icf_50x2_reg50"
  # "recall_dwell_als_2603_ft_bigp2_rank3"
  # "recall_dwell_als_2603_ft_bigp2_rank4"
#    "recall_dwell_als_2603_ft_implict_true" # 隐式反馈
    # "recall_dwell_als_2603_label_days7"
#    "recall_dwell_als_2603_ft_bigp"
#    "recall_dwell_als_2603_ft_bigp1"
#    "recall_dwell_als_2603"
#    "recall_dwell_als_2603_ft_icf_sim_tp10"
#    "recall_dwell_als_2603_ft_iter_20"
   "recall_dwell_als_2603_ft_min_sec0"
#    "recall_dwell_als_2603_ft_rank_32"
#    "recall_dwell_als_2603_ft_reg_0u1"
#    "recall_dwell_als_2603_ft_reg_1"
#    "recall_dwell_als_2603_ft_ucf_tp20"
  )
fi

echo "check arguments..."
echo "  dt: ${dt}"
for iteration in "${iterations[@]}"; do
  echo "  iteration: ${iteration}"
done

echo "start run tasks..."
for iteration in "${iterations[@]}"; do
  LOG_FILE="$ROOT_DIR/log/daily/dwell_train_${dt}_${iteration}.log"
  echo "start run iteration ${iteration}, logfile: ${LOG_FILE}"

  PYTHONPATH=$PYTHONPATH $PYSPARK_PYTHON \
    src/recall/day_recall_dwell_workflow.py \
    --iteration ${iteration} \
    --dt ${dt} \
    >> $LOG_FILE 2>&1

  echo "run iteration ${iteration} done!"
done

echo "all tasks done!"

