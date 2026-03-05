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
#  "recall_als_2603_base_als"
#  "recall_als_2603_base_n2v"
#  "recall_als_2603_base_n2v_normal"
  "recall_als_2603_base_n2vn"
#  "recall_als_2603_hp_als_iter_100"
#  "recall_als_2603_hp_als_iter_50"
#  "recall_als_2603_hp_als_rank_1"
#  "recall_als_2603_hp_als_rank_2"
#  "recall_als_2603_hp_als_rank_2_iter_5"
#  "recall_als_2603_hp_als_rank_2_iter_10"
#  "recall_als_2603_hp_als_rank_4"
#  "recall_als_2603_hp_als_rank_6"
#  "recall_als_2603_hp_als_rank_8"
#  "recall_als_2603_hp_als_rate_action1"
#  "recall_als_2603_hp_als_rate_inroom1"
#  "recall_als_2603_hp_als_v1_alpha_10"
#  "recall_als_2603_hp_als_v1_alpha_40"
#  "recall_als_2603_hp_als_v1_reg_0u1"
#  "recall_als_2603_hp_als_v1_reg_0u5"
#  "recall_als_2603_hp_n2v_dim_16"
#  "recall_als_2603_hp_n2v_iter_100"
#  "recall_als_2603_hp_n2v_iter_50"
#  "recall_als_2603_hp_n2v_window_5"
#  "recall_als_2603_hp_n2v_window_10"
  "recall_als_2603_hp_n2v_window_20"
  "recall_als_2603_hp_n2vn_dim_8"
  "recall_als_2603_hp_n2vn_dim_32"
  "recall_als_2603_hp_n2vn_iter_20"
  "recall_als_2603_hp_n2vn_mincount_1"
  "recall_als_2603_hp_n2vn_p_2"
  "recall_als_2603_hp_n2vn_q_0u5"
  "recall_als_2603_hp_n2vn_wl_40"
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
    src/recall/day_recall_workflow.py \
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