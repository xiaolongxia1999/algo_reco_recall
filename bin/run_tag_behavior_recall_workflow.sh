export JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

ROOT_DIR=${HOME}/algo_reco_recall
cd $ROOT_DIR
git checkout dev-muslim
#git pull

iteration=$1
dt=$(date +"%Y-%m-%d")
log_path=$ROOT_DIR/log/daily/tag_behavior_recall_${dt}.log

echo """
  current_time: $(date)
  run task arguments:
    iteration is [${iteration}]
    dt is [${dt}]
    log_path is [${log_path}]
"""

# 跑模型
export PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src nohup $PYSPARK_PYTHON \
src/recall/tag_behavior_recall_workflow.py \
--iteration ${iteration} \
--dt ${dt} \
>> ${log_path}

