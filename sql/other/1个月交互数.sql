-- 1个月点击交互数（2025-06-16～2025-07-16，用户数：860395 物品数：457948 点击交互数：16089078

select COUNT(DISTINCT user_id) as c_u,
  COUNT(DISTINCT post_id) as c_p,
  COUNT(1) as c_interact
FROM (
  select user_id, post_id
  from ai_muslim.ai_muslim_user_post_behavior_for_algo_incr
  where (dt between '2025-06-16' and '2025-07-16')
    and is_click=1
  group by user_id, post_id
) t
