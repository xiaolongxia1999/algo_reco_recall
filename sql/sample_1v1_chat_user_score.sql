--1v1私聊好友关系
--用途: 1v1私聊用户打分偏好，只看单向加好友


    select user_id, target_user_id as friend_id
    from
    (
        select ffirstaccountid as user_id, fsecondaccountid as target_user_id
        from
        (
            --fgrouptype：好友分组类型(0 游戏好友, 1 Facebook，2 纯聊天室好友，3 游戏好友+聊天室好友，4 fb好友+聊天室好友)
            --取聊天室好友（游戏好友较大概率不在房）
            select ffirstaccountid, fsecondaccountid
            from ods_okey.ods_yallaokey__t_accountfriend_full
            where dt='{{dt}}'
            and fisdeleted=0
            and fgrouptype in (2,3,4)
            group by ffirstaccountid, fsecondaccountid
        ) t1
        join
        (
            select faccountid
            from ods_okey.ods_okey_log__t_account_loginrecord_incr
            where dt between date_sub('{{dt}}', 14) and '{{dt}}'
            group by faccountid
        ) t2
        on t1.ffirstaccountid=t2.faccountid
    ) t1
    join
    (
        select faccountid
        from ods_okey.ods_okey_log__t_account_loginrecord_incr
        where dt between date_sub('{{dt}}', 14) and '{{dt}}'
        group by faccountid
    ) t2
    on t1.target_user_id=t2.faccountid
    join
    (
        select userid
        from dwm_okey.dwm_okey_room_metric_mic_incr
        where dt between date_sub('{{dt}}', 29) and '{{dt}}'
        group by userid
    ) t3
    on t1.target_user_id=t3.userid

