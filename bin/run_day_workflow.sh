conda activate muslim_recall
ROOT_DIR=/data/chengliang/muslim_reco_recall
cd $ROOT_DIR
git checkout master
git pull


iteration=$1
dt=$(date +"%Y-%m-%d")

echo """
  current_time: $(date)
  run task arguments:
    iteration is [${iteration}]
    dt is [${dt}]
"""

# 跑模型

PYTHONPATH=.:./src nohup python src/recall/day_recall_workflow.py \
--iteration ${iteration} \
--dt ${dt} \
>> log/log.${dt}&

## crontab -e
## 集群是utc0时区,需要写个告警,校验下数据量对不对。用户行为日志(庆明)在北京时间13:00前跑完。即utc0的早上5点。
# 1.召回任务
#PROJECT_DIR=/data/chengliang/muslim_reco_recall
#LOG_DIR=${PROJECT_DIR}/log/daily
#07 12 * * * nohup bash bin/run_day_workflow.sh --iteration "recall_als_2507" >> ${LOG_DIR}/$(date +\%Y-\%m-\%d).log 2>&1 &