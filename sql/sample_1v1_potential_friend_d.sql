-- 用户好友和潜在好友召回
-- 占位符: {{dt}}, {{N}} 好友数>=N 的用户及其记录被过滤
-- 前置:
--      okey_ai.okey_ai_user_action_d
--      okey_ai.okey_ai_room_user_meanwhile_onmic_detail_d
--      ods_okey.ods_yallaokey__t_accountfriend_full
--      ods_okey.ods_okey_log__t_account_loginrecord_incr
--      dwm_okey.dwm_okey_room_metric_mic_incr




with relation_friend AS (
    --加好友是双边的，每对好友之间有2条记录；取最近1个月，按(user_id,friend_id)去重
    select ffirstaccountid as user_id, fsecondaccountid as friend_id, fcreatetime
    from ods_okey.ods_yallaokey__t_accountfriend_full
    WHERE dt = '{{dt}}'
      and fcreatetime >= date_sub('{{dt}}', 30)
      and fisdeleted = 0
      and fgrouptype in (2, 3, 4)
    group by ffirstaccountid, fsecondaccountid,fcreatetime
),
user_friend_cnt AS (
    select user_id, count(1) as friend_cnt
    from relation_friend
    group by user_id
)

select t.user_id, t.friend_id, t.kind, t.score as weight, rank
     , coalesce(ufc.friend_cnt, 0) as friend_cnt
from
(
    select user_id, friend_id, kind, score, rank, fcreatetime
    from
    (
        select user_id
              ,friend_id
              ,1 as score
              ,row_number() over (partition by user_id order by fcreatetime desc) as rank
              ,fcreatetime
              ,'friend' as kind
        from relation_friend
    ) t1
) t
left join user_friend_cnt ufc on t.user_id = ufc.user_id
