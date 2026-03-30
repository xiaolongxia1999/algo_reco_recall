# muslim召回任务
30 9 * * * cd /data/chengliang/algo_reco_recall && git checkout dev-muslim && nohup bash bin/run_day_workflow.sh "recall_als_2507" >> log/daily/$(date +\%Y-\%m-\%d).log 2>&1 &

# dwell 分路 ALS 召回（day_recall_dwell_workflow_split_als），每天 9:30
30 9 * * * cd /data/chengliang/algo_reco_recall && git checkout dev-muslim && nohup bash bin/run_day_recall_dwell_workflow_split_als.sh "recall_dwell_als_hybrid_2603" >> log/daily/$(date +\%Y-\%m-\%d)_dwell_split_als.log 2>&1 &
