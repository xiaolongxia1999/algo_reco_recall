# muslim召回任务
30 9 * * * cd /data/chengliang/algo_reco_recall && git checkout dev-muslim && nohup bash bin/run_day_workflow.sh "recall_als_2507" >> log/daily/$(date +\%Y-\%m-\%d).log 2>&1 &
