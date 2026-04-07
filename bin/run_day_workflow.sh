export JAVA_HOME=/usr/java/jdk1.8.0_181-cloudera
HOME=/data/chengliang

ROOT_DIR=${HOME}/algo_reco_recall
cd $ROOT_DIR
git checkout dev-muslim
#git pull


iteration=$1
# 第二个参数可为 dt（YYYY-MM-DD）或 restore；第三个参数可为 restore（与 dt 联用）
# 示例: run_day_workflow.sh <iter>
#       run_day_workflow.sh <iter> <dt>
#       run_day_workflow.sh <iter> restore
#       run_day_workflow.sh <iter> <dt> restore
if [[ "${2:-}" == "restore" ]] || [[ "${2:-}" == "--restore" ]]; then
  dt=$(date +"%Y-%m-%d")
  restore_args=(--restore)
elif [[ -n "${2:-}" ]]; then
  dt=$2
  if [[ "${3:-}" == "restore" ]] || [[ "${3:-}" == "--restore" ]]; then
    restore_args=(--restore)
  else
    restore_args=()
  fi
else
  dt=$(date +"%Y-%m-%d")
  restore_args=()
fi

if [[ ${#restore_args[@]} -gt 0 ]]; then
  restore_display=on
else
  restore_display=off
fi

echo """
  current_time: $(date)
  run task arguments:
    iteration is [${iteration}]
    dt is [${dt}]
    restore is [${restore_display}]
"""

# 跑模型
export PYSPARK_PYTHON=/data/anaconda3/envs/muslim_recall/bin/python3
PYTHONPATH=$ROOT_DIR:$ROOT_DIR/src nohup $PYSPARK_PYTHON \
src/recall/day_recall_workflow.py \
--iteration ${iteration} \
--dt ${dt} \
"${restore_args[@]}" \
>> $ROOT_DIR/log/daily/train_${dt}.log

## crontab -e
## 集群是utc0时区,需要写个告警,校验下数据量对不对。用户行为日志(庆明)在北京时间13:00前跑完。即utc0的早上5点。
# 1.召回任务
#0 5 * * * cd /data/chengliang/muslim_reco_recall && nohup bash bin/run_day_workflow.sh "recall_als_2507" >> log/daily/$(date +\%Y-\%m-\%d).log 2>&1 &
# tail -f log/daily/$(date +\%Y-\%m-\%d).log -n 500
