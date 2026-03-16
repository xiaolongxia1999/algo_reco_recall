-- 用户好友和潜在好友召回
-- 前置:
--      okey_ai.okey_ai_user_action_d
--      okey_ai.okey_ai_room_user_meanwhile_onmic_detail_d
--      ods_okey.ods_yallaokey__t_accountfriend_full
--      ods_okey.ods_okey_log__t_account_loginrecord_incr
--      dwm_okey.dwm_okey_room_metric_mic_incr



-- 送礼
with send_gift AS (
    select user_id, receiver, send_gift_cnt, send_gift_amount,
    0.3 * send_gift_cnt / max(send_gift_cnt) over(partition by user_id) as send_gift_cnt_score,
    0.7 * send_gift_amount / max(send_gift_amount) over(partition by user_id) as send_gift_amount_score
    from
    (
        select user_id, receiver,
        sum(send_gift_cnt*time_attenuation_coef) as send_gift_cnt,
        sum(send_gift_amount*time_attenuation_coef) as send_gift_amount
        from
        (
            select user_id, receiver, exp(-ln(100) * DATEDIFF('{{dt}}',dt)/90) as time_attenuation_coef,
            case when count(*) >=100 then 100 else count(*) end as send_gift_cnt,
            --case when sum(send_gift_amount) >= 1000 then 1000 else sum(send_gift_amount) end as send_gift_amount
            ln(sum(send_gift_amount) +1 )  as send_gift_amount
            from
            (
                select userId as user_id, receiver,
                case when giftType='0' then giftAmount*10 else giftAmount end as send_gift_amount, dt
                from okey_ai.okey_ai_user_action_d
                where dt = '{{dt}}'
                AND actionType='gift' AND cast(giftAmount as bigint)>0
                AND receiver is not null
            ) t1
            group by user_id, receiver, dt
        ) t1
        group by user_id, receiver
    ) t1
), common_onmic AS (
    -- 用户同时在麦的次数和时长
    select user_id_1, user_id_2,
    onmic_cnt, onmic_minute,
    0.3 * onmic_cnt / max(onmic_cnt) over(partition by user_id_1) as onmic_cnt_score,
    0.7 * onmic_minute / max(onmic_minute) over(partition by user_id_1) as onmic_minute_score
    from
    (
        select user_id_1, user_id_2,
        sum(time_attenuation_coef) as onmic_cnt,
        sum(onmic_minute*time_attenuation_coef) as onmic_minute
        from
        (
            select user_id_1, user_id_2,
            case when sum(onmic_minute) > 120 then 120 else sum(onmic_minute) end as onmic_minute,
            exp(-ln(100) * DATEDIFF('{{dt}}',dt)/90) as time_attenuation_coef
            from
            (
                select user_id_1, user_id_2, onmic_minute, dt
                FROM okey_ai.okey_ai_room_user_meanwhile_onmic_detail_d
                WHERE dt = '{{dt}}'
    
                union all
    
                select user_id_2 as user_id_1, user_id_1 as user_id_2, onmic_minute, dt
                FROM okey_ai.okey_ai_room_user_meanwhile_onmic_detail_d
                WHERE dt = '{{dt}}'
            ) t1
            group by user_id_1, user_id_2, dt
        ) t1
        where onmic_minute > {{min_onmic_minute}}
        group by user_id_1, user_id_2
    ) t1
), relation_friend AS (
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
    select cast(user_id as bigint) as user_id
          ,cast(receiver as bigint) as friend_id
          ,send_gift_cnt_score + send_gift_amount_score as score
          ,'gift' as kind
    from send_gift

    union all

    select user_id_1 as user_id
          ,user_id_2 as friend_id
          ,onmic_cnt_score + onmic_minute_score as score
          ,'mic' as kind
    from common_onmic

    union all

    select user_id
          ,friend_id
          ,1 as score
          ,'friend' as kind
    from relation_friend
    ) t1
    group by user_id, friend_id, kind
) t1

