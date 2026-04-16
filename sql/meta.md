表结构

# 名称：用户日志行为（全埋点表）
# 表名: ods_muslim.ods_kafka_sailfish_biz_buried_wemuslim_incr
# 说明：
# 表结构：
字段	类型	备注
uuid	string	-
user_id	string	用户id
os	int	操作系统.1:ios ,2:安卓,4:华为
os_version	string	os,版本
event_time	bigint	事件发生的时间，一般为unix_timestamp格式，单位为毫秒
url	string	页面路径
event_name	string	事件名
event_type	int	事件类型,1：点击事件，2：页面浏览跳转事件，3：曝光事件
app_id	string	-
app_name	string	-
app_version	string	-
app_channel	string	-
app_env	int	-
ip	string	-
network_type	int	-
device_brand	string	-
device_model	string	-
carrier	string	-
ext_info	string	扩展信息
kafka_topic	string	-
kafka_partition	bigint	-
kafka_offset	bigint	-
kafka_time	timestamp	-
process_time	timestamp	flink处理时间
load_time	string	-
dt	string	分区
event_id	string	分区
# 统计说明：
视频停留时长：
    字段：durations
    过滤条件：current_page_name='postimage' and event_id=1000003 and event_name='page_quit'

帖子停留时长：
    字段：durations
    过滤条件：current_page_name='postinfo' and event_id=1000003 and event_name='page_quit'


# 名称：用户日志行为（全埋点表）
# 表名: dwd_muslim.dwd_muslim_sailfish_biz_buried_page_quit_explode_duration_incr
# 说明：这是从全埋点表抽取出的所有page_quit事件,过滤和解析时更轻量, 过滤时用current_page_name即可
# 表结构：
字段	类型	备注
uuid	string	（空）
user_id	string	用户id
os	int	操作系统.1:ios ,2:安卓,4:华为
os_version	string	os,版本
event_time	bigint	事件发生的时间，一般为unix_timestamp格式，单位为毫秒
url	string	页面路径
event_name	string	事件名
event_type	int	事件类型,1：点击事件，2：页面浏览跳转事件，3：曝光事件
app_id	string	（空）
app_name	string	（空）
app_version	string	（空）
app_channel	string	（空）
app_env	int	（空）
ip	string	（空）
network_type	int	（空）
device_brand	string	（空）
device_model	string	（空）
carrier	string	（空）
ext_info	string	扩展信息
current_page_name	string	当前页码名称
durations	decimal(18,4)	durations时长
dt	string	分区字段（DDL 中无 COMMENT，常见为日期分区）


# 名称：用户社区模块行为日志
# 表名: ods_muslim.ods_kafka_yalla_muslim_chpostoperating_incr_explode
# 说明：行为包含（曝光、点击、点赞、收藏、分享等）
# 建表语句：
字段	类型	备注
user_id	bigint	操作人的用户id
f_language	int	用户APP设置语言
device_no	string	设备编号
app_version	string	app版本
sys_version	string	操作系统版本
device_type	int	设备类型 1-安卓,2,ios 4-鸿蒙
source_id	string	当前tab页
session_id	string	推荐会话id
page	int	推荐分页
index_in_page	int	推荐分页中序号
post_id	string	帖子id
post_author_id	bigint	帖子作者id
post_author_language	int	帖子作者语言
post_type	int	帖子类型:1文本，2媒体内容,3古兰经,4媒体内容(视频文字)
post_text_num	bigint	文本字数(字节数)
post_pic_num	int	图片数几张
quran_juzi_id	bigint	古兰经句子id
post_oper_type	int	操作类型：1发布、2曝光、3浏览帖子详情、4浏览图片详情、5点赞、6取消点赞、7评论、8分享、9举报、10屏蔽
comment_id	string	评论时上报
comment_total_count	int	当前评论总数
praise_total_count	int	当前点赞总数
operating_time	bigint	操作时间戳
region_post	string	定位贴(非定位贴视为空，定位贴时json上报定位维度、国家、城市(city)、地区
lottery_post_url	string	抽奖活动贴url
video_size	bigint	视频大小
video_durations	bigint	视频时长
kafka_topic	string	
kafka_partition	bigint	
kafka_offset	bigint	
kafka_time	timestamp	
process_time	timestamp	
load_time	string	
dt（分区）	string	分区字段（PARTITIONED BY）


# 名称：帖子表（每天全量）
# 表名: ods_muslim.ods_muslim_ummah__ummah_post_full
# 说明：不是分区表，是mysql中的实时表
# 建表语句：
字段名称,数据类型,备注说明
id,string,帖子唯一 ID
f_creator_id,bigint,创建者 User ID
f_creator_language,bigint,创建时语言枚举：1.英文 2.阿语 3.乌尔都语 4.印地语 5.法语 6.印尼语
f_topic_id,string,话题 ID
f_text,string,文本内容
f_content_type,bigint,内容类型标识
f_position,string,"地理位置坐标（经纬度：lng,lat）"
f_pray_count,bigint,祈福数量（宗教产品核心指标）
f_comment_count,bigint,评论数量
f_auto_review,tinyint,机审结果：1 待审核，2 通过，3 不通过
f_admin_review,tinyint,人审结果：1 待审核，2 通过，3 不通过
f_admin_delete,tinyint,后台删除标志：0 否，1 是
f_admin_blocked,tinyint,后台运营屏蔽：0 否，1 是
f_admin_refined,tinyint,后台加精（精华帖）：0 否，1 是
f_post_time_ms,bigint,帖子发布时间戳（毫秒）
create_time,timestamp,记录创建时间
update_time,timestamp,记录最后修改时间
is_delete,tinyint,逻辑删除标志：0 未删除，1 删除
f_content,string,帖子多媒体/结构化内容（PB 序列化后的字符串）
f_last_recall_ms,bigint,帖子最后可被召回的时间戳（用于控制生命周期）
f_lottery_url,string,抽奖活动链接地址
f_poi,string,位置名称信息
f_favorite_count,bigint,收藏数量
f_forward_count,bigint,转发数量
f_remark,string,后台运营备注信息
f_forwarded_post_id,string,直接转发的父帖子 ID
f_original_post_id,string,转发链路的最顶层原始帖子 ID
f_visible_status,tinyint,可见性：1 全员可见，2 仅自己可见
f_recv_gift_count,bigint,收礼数量（影响您北极星指标的关键字段）
f_admin_has_passed,bigint,历史是否曾通过审核：0 否，1 有
f_jump_info_key,string,跳转协议/信息的关联 Key
f_place_id,string,位置 ID（可关联地址库查详细位置）
dt,string,分区字段：日期（yyyy-MM-dd）


# 名称：帖子特征表（全量）
# 表名: muslim_recommend.ummah_post_feature
# 说明：
# 建表语句：
id varchar(50) 帖子id
user_id bigint 作者id
pub_language tinyint 用户创建时语言类型枚举值;1.English,2.Arabic (阿语),3.Urdu (乌尔都语),4.Hindi (印地语),5.French (法语),6.Indonesia(印尼)
post_type tinyint 帖子内容类型
pub_country varchar(20) 发帖时的国家code
position varchar(255) 地理位置： lng,lat
topic_id varchar(255) 话题id
view_count int 累计曝光数
pray_count int 累计祈福数
click_count int 累计点击数
share_count int 累计分享数
comment_count int 累计评论数
post_score float 帖子得分
block_count int 累计屏蔽数
report_count int 累计举报数
is_delete tinyint unsigned 删除 0否 1是
admin_blocked tinyint 是否后台运营屏蔽 0否 1是
c_time datetime(3) 创建时间
u_time datetime(3) 最后修改时间
visible_status tinyint 可见性状态 1都可见 2仅自己可见
post_text text 帖子原始文本内容
post_context text 帖子里面包含的附件url等信息
generated_description varchar(1024) AI生成的帖子摘要或描述
description_vector blob 描述文本的向量化表示，用于相似度计算
category varchar(255) 帖子所属的主要分类，可为单个或多个（JSON/逗-号分隔）
recommended_tags varchar(255) AI推荐的相关标签，用于内容发现（JSON/逗号分隔）
tag_match_score tinyint unsigned 帖子内容与标签的匹配度得分 (0-100)
content_quality_score tinyint unsigned AI对帖子内容质量的综合评分 (0-100)
is_black_screen tinyint 是否黑屏:1-是,0-否
is_logo tinyint 是否带logo:1-是,0-否
logo_name varchar(128) 检测到的logo名称