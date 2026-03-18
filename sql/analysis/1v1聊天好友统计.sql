----1.所有好友数量分组统计
--select fgrouptype, count(1) c
--from (
--
--        select fgrouptype,ffirstaccountid as user_id, fsecondaccountid as target_user_id
--        from
--        (
--            --fgrouptype：好友分组类型(0 游戏好友, 1 Facebook，2 纯聊天室好友，3 游戏好友+聊天室好友，4 fb好友+聊天室好友)
--            --取聊天室好友（游戏好友较大概率不在房）
--            select fgrouptype,ffirstaccountid, fsecondaccountid
--            from ods_okey.ods_yallaokey__t_accountfriend_full
--            where dt='{{dt}}'
--            and fisdeleted=0
--            --and fgrouptype in (2,3)
--            group by fgrouptype,ffirstaccountid, fsecondaccountid
--        ) t1
--) t2
--group by fgrouptype
--order by fgrouptype

--1.2 指定日期后的数量统计
select fgrouptype, count(1) c
from
(
    --fgrouptype：好友分组类型(0 游戏好友, 1 Facebook，2 纯聊天室好友，3 游戏好友+聊天室好友，4 fb好友+聊天室好友)
    --取聊天室好友（游戏好友较大概率不在房）
    select fgrouptype,ffirstaccountid, fsecondaccountid
    from ods_okey.ods_yallaokey__t_accountfriend_full
    where dt='{{dt}}'
        and fcreatetime >= date_sub('{{dt}}', 360)
        and fisdeleted=0
        and fgrouptype in (2,3,4)
    group by fgrouptype,ffirstaccountid, fsecondaccountid
) t1
group by fgrouptype
order by fgrouptype;

-- 2. 用户好友数量分布：按好友数分组，统计用户个数、占比
with user_friend_cnt as (
    select user_id, count(1) as friend_cnt
    from (
        select ffirstaccountid as user_id, fsecondaccountid as friend_id
        from ods_okey.ods_yallaokey__t_accountfriend_full
        where dt='{{dt}}'
            --and fcreatetime >= date_sub('{{dt}}', 360)
            and fisdeleted=0
            and fgrouptype in (2,3,4)
        group by ffirstaccountid, fsecondaccountid

        -- union all 

        -- select fsecondaccountid as user_id, ffirstaccountid as friend_id
        -- from ods_okey.ods_yallaokey__t_accountfriend_full
        -- where dt='{{dt}}'
        --     --and fcreatetime >= date_sub('{{dt}}', 360)
        --     and fisdeleted=0
        --     and fgrouptype in (2,3,4)
        -- group by ffirstaccountid, fsecondaccountid
    ) t
    group by user_id
)
select
    friend_cnt,
    user_cnt,
    round(user_cnt * 100.0 / sum(user_cnt) over(), 2) as pct
from (
    select friend_cnt, count(1) as user_cnt
    from user_friend_cnt
    group by friend_cnt
) t
order by friend_cnt