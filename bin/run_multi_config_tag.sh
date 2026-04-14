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

mkdir -p $ROOT_DIR/log/bc_tag

# 参数定义
dt='2026-04-14'
iterations=(
#  "recall_tag_behavior_tfidf_2604"
#  "recall_tag_behavior_tfidf_test"
#  "recall_tag_behavior_tfidf_test_dwellonly"
 "recall_tag_behavior_tfidf_test_dwellonly_ft_wo_td"
 "recall_tag_behavior_tfidf_test_dwellonly_ft_wo_tfidf"
 "recall_tag_behavior_tfidf_test_dwellonly_ft_wo_tfidf_td"
  # "recall_tag_behavior_tfidf_2604"
)

echo "check arguments..."
for iteration in "${iterations[@]}"; do
    echo "iteration ${iteration}"
done

echo "start run tasks..."
for iteration in "${iterations[@]}"; do
    echo "start run iteration ${iteration}"
    echo """
        start run
          iteration is [${iteration}]
          dt is [${dt}]
        logfile: log/bc_tag/${iteration}.log
    """
    PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
    src/recall/tag_behavior_recall_workflow.py \
    --iteration ${iteration} \
    --dt ${dt} \
    >> $ROOT_DIR/log/bc_tag/${iteration}.log 2>&1
    echo "run iteration ${iteration} done!"

    if [ $? -ne 0 ]; then
        echo "Error processing ${iteration}, skipping..." >> "$ROOT_DIR/log/bc_tag/${iteration}.log"
    fi
done

# nohup bash bin/run_multi_config_tag.sh >> log/log.run_multi_config_tag.log 2>&1 &
# tail -f log/log.run_multi_config_tag.log -n 500
