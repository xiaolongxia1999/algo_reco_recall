conda activate muslim_recall
ROOT_DIR=/data/chengliang/muslim_reco_recall
cd $ROOT_DIR
git checkout master
git pull

export dt=$(date +"%Y-%m-%d")

export iteration=$1
export dt=$2

# 跑模型

PYTHONPATH=.:./src nohup python src/recall/day_recall_workflow.py \
--iteration $iteration \
--dt $dt \
--eval \
--save \
>> log/log.recall_0716_restore &
tail -f log/log.recall_0716_restore -n 500


    parser = argparse.ArgumentParser()
    parser.add_argument('--iteration',type=str, required=True, help='迭代版本，示例: recall_als_2507')
    parser.add_argument('--dt', type=str, required=True, help='任务执行日期')
    parser.add_argument('--reload_datasource', action='store_true', help='是否重载数据')
    parser.add_argument('--restore', action='store_true', help='任务执行日期')
    parser.add_argument('--eval', action='store_true', help='是否评估')
    parser.add_argument('--save', action='store_true', help='是否保存')



