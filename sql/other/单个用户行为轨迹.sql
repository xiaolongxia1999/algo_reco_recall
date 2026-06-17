--获取有ummah曝光的user_id
select user_id,ext_info from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
where dt='2025-07-01' and get_json_object(ext_info, '$.current_page_name')='ummah'
and get_json_object(ext_info, '$.buttion_name')='ummah_post_expo'
limit 10


--获取该用户从ummah入口
select * from (
select uuid
  ,user_id
  ,get_json_object(ext_info, '$.post_id') as post_id
  ,get_json_object(ext_info, '$.current_page_name') as current_page_name
  ,get_json_object(ext_info, '$.button_name') as button_name
  ,cast(event_time as bigint)                   as event_time
  ,from_unixtime(cast(event_time as bigint) / 1000  , 'yyyy-MM-dd HH:mm:ss') as event_time_human
  ,case get_json_object(ext_info, '$.current_page_name')
      when 'ummah' then 1 when 'postinfo' then 1 when 'postimage' then 1 else 0 end as is_target_page
from ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
where dt='2025-07-01'
  and user_id='90970052'
  -- limit 50
) t1
  -- and get_json_object(ext_info, '$.current_page_name') in ('ummah','postinfo','postimage')
order by event_time asc

推荐系统中，要进行ucf、icf2路召回，假设已经有了ALS分解好的user、item的向量（维度为10），想为每个用户离线计算好。
实时性：召回路都是离线T+1召回，即前一天为每个user计算好待召回的item_id列表
资源：16核，64g内存
要求：在上述资源限制下，尽可能快的计算，尤其是分布式计算，pyspark实现
条件：有一个用户-item的点击列表（用它可以构建user-item评分矩阵，评分即为是否点击，user_embedding_df是用户向量表，item_embedding_df是物品向量表
计算方式：
    ucf召回：为每个用户查找最相似的top5用户，获取每个用户点击过的item集合。并为所有item打分。打分方式：某个item被多个用户点击过，需要根据用户的相似度加权。例如：user_1看过item_1，则user_1和被推荐用户的用户余弦相似度，作为item_1的权重
    icf召回：类似逻辑

