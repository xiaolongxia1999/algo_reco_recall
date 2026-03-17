#!/bin/bash
# 潜在好友 Node2Vec 搜参：可指定多个版本，配置中 list 参数会遍历，训练并可视化，保存路径含参数

set +e

JAVA_HOME=${JAVA_HOME:-/usr/java/jdk1.8.0_181-cloudera}
ROOT_DIR=${ROOT_DIR:-$(cd "$(dirname "$0")/.." && pwd)}
PYSPARK_PYTHON=${PYSPARK_PYTHON:-/data/anaconda3/envs/muslim_recall/bin/python3}

export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export PYSPARK_DRIVER_PYTHON=$PYSPARK_PYTHON
export PYSPARK_EXECUTOR_PYTHON=$PYSPARK_PYTHON

# conda activate muslim_recall  # 按需取消注释

cd "$ROOT_DIR"
# git checkout dev-okey  # 按需取消注释

mkdir -p "$ROOT_DIR/log/okey/hp"

# 参数定义
dt='2026-03-01'
kinds='friend'
# data_path=''  # 指定则从本地读，不指定则从 Doris 读
data_path=''

iterations=(
  # "potential_friend_hp_search"
#  "potential_friend_hp_search_ncluster_tiny"
  "potential_friend_hp_search_ncluster_tiny_l2"
)

echo "check arguments..."
for iteration in "${iterations[@]}"; do
    echo "  iteration: ${iteration}"
done
echo "  dt: ${dt}"
echo "  kinds: ${kinds}"
echo "  data_path: ${data_path:-'(从 Doris 读)'}"

echo "start run tasks..."
for iteration in "${iterations[@]}"; do
    start_time=$(date +%s)
    echo "start run iteration ${iteration}"
    echo "  iteration=[${iteration}], dt=[${dt}], kinds=[${kinds}], logfile=log/okey/hp/${iteration}.log"

    if [ -n "$data_path" ]; then
        PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
            src/recall/potential_friend_hp_search.py \
            --iteration "${iteration}" \
            --data_path "${data_path}" \
            --kinds "${kinds}" \
            >> "$ROOT_DIR/log/okey/hp/${iteration}.log" 2>&1
    else
        PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
            src/recall/potential_friend_hp_search.py \
            --iteration "${iteration}" \
            --dt "${dt}" \
            --kinds "${kinds}" \
            >> "$ROOT_DIR/log/okey/hp/${iteration}.log" 2>&1
    fi

    end_time=$(date +%s)
    duration=$((end_time - start_time))
    hours=$((duration / 3600))
    minutes=$(((duration % 3600) / 60))
    seconds=$((duration % 60))
    echo "run iteration ${iteration} done! [耗时: ${hours}h ${minutes}m ${seconds}s (${duration}s)]"

    if [ $? -ne 0 ]; then
        echo "Error processing ${iteration}, check log/okey/hp/${iteration}.log"
    fi
done

# nohup bash bin/run_potential_friend_hp_search.sh >> log/okey/hp/log.hp_search.log 2>&1 &
# tail -f log/okey/hp/log.hp_search.log -n 500
