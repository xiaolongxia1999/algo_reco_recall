-- 用户好友和潜在好友召回
-- 前置:
--      okey_ai.okey_ai_user_action_d
--      okey_ai.okey_ai_room_user_meanwhile_onmic_detail_d
--      ods_okey.ods_yallaokey__t_accountfriend_full
--      ods_okey.ods_okey_log__t_account_loginrecord_incr
--      dwm_okey.dwm_okey_room_metric_mic_incr



-- 送礼
with relation_friend AS (
    select dt, ffirstaccountid as user_id, fsecondaccountid as friend_id
    from ods_okey.ods_yallaokey__t_accountfriend_full
    WHERE dt = '{{dt}}'
      and fisdeleted = 0
      and fgrouptype in (2, 3, 4)
    union all
    select dt, fsecondaccountid as user_id, ffirstaccountid as friend_id
    from ods_okey.ods_yallaokey__t_accountfriend_full
    WHERE dt = '{{dt}}'
      and fisdeleted = 0
      and fgrouptype in (2, 3, 4)
)

select user_id, friend_id, kind, score as weight
from
(
    select user_id, friend_id, kind, sum(score) as score
    from
    (
        select user_id
              ,friend_id
              ,1 as score
              ,'friend' as kind
        from relation_friend
    ) t1
    group by user_id, friend_id, kind
) t1

