#!/bin/bash
# 多数据集训练：data.min_friend_cnt 为列表时，按 N 生成多个数据集，每个做一次 Node2Vec 训练

set +e

JAVA_HOME=${JAVA_HOME:-/usr/java/jdk1.8.0_181-cloudera}
ROOT_DIR=${ROOT_DIR:-$(cd "$(dirname "$0")/.." && pwd)}
PYSPARK_PYTHON=${PYSPARK_PYTHON:-/data/anaconda3/envs/muslim_recall/bin/python3}

export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export PYSPARK_DRIVER_PYTHON=$PYSPARK_PYTHON
export PYSPARK_EXECUTOR_PYTHON=$PYSPARK_PYTHON

cd "$ROOT_DIR"
mkdir -p "$ROOT_DIR/log/okey/hp"

dt='2026-03-01'
kinds='friend'
data_path=''

iterations=(
  "potential_friend_multi_dataset"
)

echo "check arguments..."
for iteration in "${iterations[@]}"; do
    echo "  iteration: ${iteration}"
done

echo "start run tasks..."
for iteration in "${iterations[@]}"; do
    start_time=$(date +%s)
    echo "start run iteration ${iteration}"

    if [ -n "$data_path" ]; then
        PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
            src/recall/potential_friend_multi_dataset.py \
            --iteration "${iteration}" \
            --data_path "${data_path}" \
            --kinds "${kinds}" \
            >> "$ROOT_DIR/log/okey/hp/${iteration}.log" 2>&1
    else
        PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src $PYSPARK_PYTHON \
            src/recall/potential_friend_multi_dataset.py \
            --iteration "${iteration}" \
            --dt "${dt}" \
            --kinds "${kinds}" \
            >> "$ROOT_DIR/log/okey/hp/${iteration}.log" 2>&1
    fi

    end_time=$(date +%s)
    duration=$((end_time - start_time))
    echo "run iteration ${iteration} done! [耗时: $((duration/3600))h $((duration%3600/60))m $((duration%60))s]"
done
