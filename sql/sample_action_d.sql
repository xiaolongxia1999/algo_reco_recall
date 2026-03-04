--推荐场景下,进房样本，用于聚合进房历史、进房轨迹
with trace as (
    select
         expose.dt as dt
        ,expose.userid as userid
        ,expose.barroomid as roomid
        ,expose.sessionid as sessionid
        ,if(inroom.sessionid is not null,1,0) as is_inroom
        ,inroom.timestap  as inroom_ts
        ,if(mic.sessionid is not null,1,0) as is_onmic
        ,if(text.sessionid is not null,1,0)    as is_text
        ,if(gift.sessionid is not null,1,0)    as is_send_gift
        ,if(giftcount is not null,giftcount,0) as giftcount
        ,if(giftamount is not null,giftamount,0) as giftamount
        ,if(giftvalue is not null,giftvalue,0) as giftvalue
    from (
        select dt,list_id as barroomid
              ,dbuse_userid as userid
              ,dbuse_sessionid as sessionid
        from ods_okey.ods_kafka_okey_service_recommend_biz_log_prod_incr_explode
        where (dt between '{{start}}' and '{{end}}')
            and dbuse_scenario='okey_recommend'
            and dbuse_sessionid is not null
            and dbuse_sessionid <> ''
        group by dt,dbuse_userid,list_id,dbuse_sessionid
    ) expose
    join (
        select id, idx, pretty_id
        from ods_unichat.ods_chatroom__t_room_full
        where dt = '{{end}}'
    )room_base
    on expose.barroomid = room_base.id
    left join
    (
        select dt, barroomid, userid, sessionid, timestap
        from dwm_okey.dwm_okey_room_metric_loginroom_incr
        where (dt between '{{start}}' and '{{end}}')
        and actiontype = "logINRoom"
        and action = "in"
        group by dt, barroomid, userid, sessionid, timestap
    )inroom
    on expose.dt = inroom.dt
    and expose.userid = inroom.userid
    and room_base.idx = inroom.barroomid
    and expose.sessionid = inroom.sessionid
    left join (
        select dt, barroomid, userid, sessionid, max(onmictime)onmictime --todo:在麦时间去重
        from dwm_okey.dwm_okey_room_metric_mic_incr
        where (dt between '{{start}}' and '{{end}}')
        and actiontype = "mic"
        and action = "off"
        group by dt, barroomid, userid, sessionid
    )mic
    on expose.dt=mic.dt
    and expose.userid = mic.userid
    and room_base.idx  = mic.barroomid
    and expose.sessionid = mic.sessionid
    left join(
        select dt, barroomid, userid, sessionid, count(1) text_count
        from dwm_okey.dwm_okey_room_metric_text_incr
        where (dt between '{{start}}' and '{{end}}')
        and  actiontype = "text"
        group by dt, barroomid, userid, sessionid
    )text
    on expose.dt = text.dt
    and expose.userid = text.userid
    and room_base.idx  = text.barroomid
    and expose.sessionid = text.sessionid
    left join(
        select g0.dt as dt,userid,barroomid,sessionid
              ,sum(is_jewllery) as giftcount
              ,sum(giftamount*is_jewllery) as giftamount
              ,sum(giftamount*price*is_jewllery) as giftvalue
        from (
            select dt,userid,barroomid,sessionid,giftid,giftamount
            from dwm_okey.dwm_okey_room_metric_gift_incr
            where (dt between '{{start}}' and '{{end}}')
                and actiontype = "gift"
        ) g0
        left join (
            select dt, id, price
                  --//gift_type说明：礼物类型： 物类型： 0:默认 1 免费礼物 2 财富等级礼物 3 皇室等级礼物。除了1，都消耗宝石，都是宝石礼物
                  ,case gift_type when 1 then 0.0 else 1.0 end AS is_jewllery --单位：消耗宝石礼物
            from ods_unichat.ods_chatroom__t_prop_full
            where (dt between '{{start}}' and '{{end}}')
        ) g1
        on g0.giftid=g1.id and g0.dt=g1.dt
        group by dt, barroomid, userid, sessionid
    )gift
    on expose.userid = gift.userid
    and room_base.idx  = gift.barroomid
    and expose.sessionid = gift.sessionid
    where inroom.sessionid is not null
)

select * from trace --limit 1000

----轨迹
----select * from trace limit 1000
--
--
----用于评分矩阵
--select dt, userid, barroomid as roomid
--      ,sum(is_inroom) as inroom_cnt
--      ,sum(is_onmic) as mic_cnt
--      ,sum(is_text) as text_cnt
--      ,sum(is_send_gift) as gift_cnt
--      ,sum(giftcount)  as giftcount --房间送钻石次数
--      ,sum(giftamount) as giftamount --房间送钻石件数
--      ,sum(giftvalue)  as giftvalue  --房间送钻石金额
--from trace
--group by dt, userid, barroomid, sessionid
--limit 1000



