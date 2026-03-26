-- 帖子特征表（全量）：筛选 recommended_tags 非空的帖子
-- 表: muslim_recommend.ummah_post_feature（MySQL）
-- 输出: id, f_topic_id, category, recommended_tags
select
    id,
    topic_id as f_topic_id,
    category,
    recommended_tags
from muslim_recommend.ummah_post_feature
where recommended_tags is not null
  and trim(recommended_tags) <> ''
  limit 1000
  ;

