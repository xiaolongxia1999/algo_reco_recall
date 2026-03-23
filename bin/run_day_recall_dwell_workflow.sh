export JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

ROOT_DIR=${HOME}/algo_reco_recall
cd $ROOT_DIR

# 可选：如果你需要固定分支，可打开下一行
# git checkout dev-muslim

iteration=$1
dt=$2
if [ -z "$dt" ]; then
  dt=$(date +"%Y-%m-%d")
fi

echo """
  current_time: $(date)
  run task arguments:
    iteration is [${iteration}]
    dt is [${dt}]
"""

LOG_FILE=$ROOT_DIR/log/daily/dwell_train_${dt}.log
echo "run start! logfile: $LOG_FILE"


# 跑召回模型
export PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
src/recall/day_recall_dwell_workflow.py \
--iteration ${iteration} \
--dt ${dt} \
>> $LOG_FILE 

echo "run done!"
