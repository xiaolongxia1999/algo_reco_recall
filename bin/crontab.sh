# muslim召回任务
30 1 * * * cd /data/chengliang/muslim_reco_recall && nohup bash bin/run_day_workflow.sh "recall_als_2507" >> log/daily/$(date +\%Y-\%m-\%d).log 2>&1 &

