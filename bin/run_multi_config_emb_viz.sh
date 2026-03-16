#!/bin/bash

set +e

JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
ROOT_DIR=${HOME}/algo_reco_recall

conda activate muslim_recall

cd $ROOT_DIR
git checkout dev-okey
#git pull


# 参数定义
dt='2026-03-01'
iterations=(
#  "potential_friend_base"
#  "potential_friend_base_d14"
#  "potential_friend_base_iter20"
#  "potential_friend_base_numwalks20"
#  "potential_friend_base_p2"
#  "potential_friend_base_q0u5"
#  "potential_friend_base_walklength_40"
#  "potential_friend_base_window5"
#  "potential_friend_base_onmic_5min"
#  "potential_friend_base_onmic_10min"
#  "potential_friend_base_onmic_15min"
#  "potential_friend_base_onmic_30min"
#  "potential_friend_base_onmic_60min"
  "potential_friend_base_rf"
  "potential_friend_base_rf_p0u5"
  "potential_friend_base_rf_p2"
  "potential_friend_base_rf_p4"
  "potential_friend_base_rf_p8"
  "potential_friend_base_rf_q0u5"
  "potential_friend_base_rf_q2"
  "potential_friend_base_rf_q4"
  "potential_friend_base_rf_q8"
)

echo "check arguments..."
for iteration in "${iterations[@]}"; do
    echo "iteration ${iteration}"
done

echo "start run tasks..."
# 执行任务
for iteration in "${iterations[@]}"; do
    start_time=$(date +%s)
    # 执行 Python 脚本并将日志输出到文件
    echo "start run iteration ${iteration}"
    echo """
        start run
          iteration is [${iteration}]
          dt is [${dt}]
        logfile: log/okey/hp/${iteration}.log
    """
    # 跑模型
    PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
    src/recall/potential_friend_workflow.py \
    --iteration ${iteration} \
    --dt ${dt} \
    >> $ROOT_DIR/log/okey/hp/${iteration}.log 2>&1
    echo "run iteration ${iteration} done!"

    # 记录结束时间并计算耗时
    end_time=$(date +%s)
    duration=$((end_time - start_time))
    hours=$((duration / 3600))
    minutes=$(((duration % 3600) / 60))
    seconds=$((duration % 60))
    echo "run iteration ${iteration} done! [耗时: ${hours}h ${minutes}m ${seconds}s (${duration}s)]"

    # 如果 Python 脚本失败，输出错误信息并继续
    if [ $? -ne 0 ]; then
        echo "Error processing $element, skipping..." >> "$ROOT_DIR/log/bc/${iteration}.log"
    fi
done

# nohup bash bin/run_multi_config.sh >> log/okey/hp/log.run_multi_config.log 2>&1 &
# tail -f log/okey/hp/log.run_multi_config.log -n 500