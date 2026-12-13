# 🔌 API 导览

以下路径以 Go API 为准。通过前端入口访问时，使用 `/api` 前缀。除 SSE 和健康检查等 GET 入口外，下表列出的应用接口使用 POST。

| 路径 | 功能 |
| --- | --- |
| `/account/*` | 注册、登录、刷新 Token、退出、改名改密、资料和个人主页 |
| `/video/*` | 普通与分片上传、封面、发布、删除、详情和作者作品 |
| `/feed/listLatest`、`/feed/listByFollowing` | 最新流与登录后的关注流。首屏传 `{"limit":10}`，翻页时成对传入 `latest_time`（Unix 毫秒）和 `id_before`，值来自上一页的 `next_time` 和 `next_id_before`。 |
| `/feed/listLikesCount`、`/feed/listByPopularity`、`/feed/listByTag` | 点赞榜、热榜和话题流 |
| `/like/*` | 点赞和取消点赞需要 `request_id`、`video_id`、`desired_liked`。同一操作重试时复用原请求字段。通过 `/like/isLiked` 和 `/like/listMyLikedVideos` 查询已应用的状态。 |
| `/comment/*`、`/social/*` | 发布和删除评论、`@username` 提及、关注与取关、粉丝和关注列表 |
| `/message/*`、`/notification/*` | 私信、通知列表、未读统计和标记已读。`GET /notification/stream` 提供 SSE 通知。 |

接口方法与鉴权以 [Gin 路由](../../backend/internal/http/router.go) 和 [通知路由](../../backend/internal/notification/sse.go) 为准。可导入 [Postman 集合](../../tools/postman/collection.json) 进行手工调试。最新流示例会保存并在下一次请求中使用复合游标。

### 业务接口补充

通过 Web 访问时路径前加 `/api`。以下均为 POST JSON，登录请求使用 `Authorization: Bearer <token>`。

| 路径 | 参数与约束 | 结果 |
|---|---|---|
| /account/changePassword | 登录后提交 old_password、new_password，密码非空且不超过 72 字节 | 撤销会话，需重新登录 |
| /account/refresh | refresh_token，数据库记录 7 天有效期，旧记录无有效期需重新登录 | 新访问令牌 |
| /account/updateProfile | 登录后传 bio，空串可清空，最多 255 字 | 更新简介 |
| /search/all | keyword 去掉前导 # 后为 1–100 字，limit 默认 20、最高 30。topics_only=true 时仅返回话题，允许空关键词 | videos、users、tags，分别匹配标题或描述、用户名、话题名 |
| /video/displayMeta | video_ids 为 1–50 个正整数 | items 含 video_id、author、tags、comment_count、is_following，匿名关注状态为 false |
| /social/isFollowing | 登录后传 vlogger_id | is_following |
| /comment/list | video_id，续页传上次 next_cursor 对象 | items 按时间、ID 倒序，每页 20 条，含 total、has_more、next_cursor |
| /comment/publish | 登录后传 video_id、content，去空白后 1–500 字 | comment、avatar_url |
| /message/send | 登录后传 to_id、content，限其他有效账号和 1–1000 字 | 新消息 |

普通上传和分片完成均返回同源 /static 路径。分片使用每片及整文件 MD5。发布仅接受本人上传的视频与封面，文件签名检查不保证所有编码都能在浏览器解码。删除作品时清理关联评论、点赞与标签关系，保留媒体文件以免误删复用资源。旧版 /comment/listAll 仍可用。
