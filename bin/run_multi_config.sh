#!/bin/bash

set +e

JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

PYSPARK_PYTHON=${HOME}/miniconda3/envs/muslim_recall/bin/python3
ROOT_DIR=${HOME}/algo_reco_recall

conda activate muslim_recall

cd $ROOT_DIR
git checkout dev-muslim
#git pull


# 参数定义
dt='2025-07-15'
iterations=(
#  # icf的topN相似用户
#  "recall_als_2507_icf_big_fix_weight_icf_top5_bc"
#  "recall_als_2507_icf_big_fix_weight_icf_top20_bc"
#  "recall_als_2507_icf_big_fix_weight_icf_top50_bc"
#  # ALS秩
#  "recall_als_2507_icf_big_fix_weight_rank8_bc"
#  "recall_als_2507_icf_big_fix_weight_rank32_bc"
#  "recall_als_2507_icf_big_fix_weight_rank64_bc"
#  # ucf的topN相似用户
#  "recall_als_2507_icf_big_fix_weight_ucf_top5_bc"
#  "recall_als_2507_icf_big_fix_weight_ucf_top10_bc"
#  "recall_als_2507_icf_big_fix_weight_ucf_top20_bc"
#  "recall_als_2507_icf_big_fix_weight_ucf_top50_bc"
#  # ALS训练轮次
#  "recall_als_2507_icf_big_iter200_bc"
#  "recall_als_2507_icf_big_iter500_bc"
#  "recall_als_2507_icf_big_iter1000_bc"
#  # node2vec
#  "recall_als_2507_icf_big_fix_weight_n2v_dim_16_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_dim_32_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_dim_64_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_dim_128_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_iter_10_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_iter_20_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_iter_50_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_iter_100_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_window_5_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_window_10_bc"
#  "recall_als_2507_icf_big_fix_weight_n2v_window_20_bc"
  # 贪婪调优
  "recall_als_2507_icf_big_fix_weight_greedy"
)

echo "check arguments..."
for iteration in "${iterations[@]}"; do
    echo "iteration ${iteration}"
done

echo "start run tasks..."
# 执行任务
for iteration in "${iterations[@]}"; do
    # 执行 Python 脚本并将日志输出到文件
    echo "start run iteration ${iteration}"
    echo """
        start run
          iteration is [${iteration}]
          dt is [${dt}]
        logfile: log/bc/${iteration}.log
    """
    # 跑模型
    PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
    src/recall/day_recall_workflow_debug.py \
    --iteration ${iteration} \
    --dt ${dt} \
    >> $ROOT_DIR/log/bc/${iteration}.log 2>&1
    echo "run iteration ${iteration} done!"

    # 如果 Python 脚本失败，输出错误信息并继续
    if [ $? -ne 0 ]; then
        echo "Error processing $element, skipping..." >> "$ROOT_DIR/log/bc/${iteration}.log"
    fi
done

# nohup bash bin/run_multi_config.sh >> log/log.run_multi_config.log 2>&1 &
# tail -f log/log.run_multi_config.log -n 500