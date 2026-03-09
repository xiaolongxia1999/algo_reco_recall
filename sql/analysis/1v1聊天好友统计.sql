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
        and fgrouptype in (2,3)
    group by fgrouptype,ffirstaccountid, fsecondaccountid
) t1
group by fgrouptype
order by fgrouptype