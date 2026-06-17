

--1、礼物（积分、金币）
--dt	send_status	sender_cnt	recv_cnt	recv_post_cnt	point_cnt	gold_cnt	other_gift_cnt
--2025-07-08	2	171318	29873	189845	507481	507481	507481
--2025-07-08	3	136	93	143	228	228	228
select
       dt
      ,send_status
      ,count(distinct sender) as sender_cnt
      ,count(distinct receiver) as recv_cnt
      ,count(distinct recv_post_id) as recv_post_cnt
      ,count(case when gift_type=1 then 1 else 0 end) as point_cnt
      ,count(case when gift_type=2 then 1 else 0 end) as gold_cnt
      ,count(case when gift_type=0 then 1 else 0 end) as other_gift_cnt
from ods_muslim.ods_muslim_ummah__ummah_gift_record_full
where dt between '2025-07-08' and '2025-07-08'
    and is_delete=0
group by dt,send_status
order by dt,send_status asc




ssh://git@code.yalla.live:23596/data/data_group_yalla_algorithm/yalla-muslim-recommend.git