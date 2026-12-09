# HTTP 接口

| 方法 | 路径 | 响应 |
| --- | --- | --- |
| GET | /health | 数据库就绪状态与 WAL 模式 |
| GET | /v1/actions | 可执行的业务动作名 |
| POST | /v1/actions/{action} | 执行 JSON 对象并返回 result 及 replayed |
| GET | /v1/audit?limit=25 | 最近已提交动作，limit 可取 1–100 |

POST 请求使用 application/json 和固定 Content-Length，最多 256 KiB。错误返回
`{"error":{"code":"…","message":"…"}}`。400 表示请求格式错误，404 表示路由或动作
不存在，409 表示状态冲突，422 表示业务参数非法，503 表示暂时不可用。

只有明确声明可重放的动作才使用 Idempotency-Key。业务读取始终重新读取状态或权限。
审计接口只返回动作、时间和输入摘要。

## 跨场次漂移复核动作

`register-broadcast-session`、`seal-broadcast-session`、`list-broadcast-sessions`、
`create-drift-review`、`read-drift-review`、`list-drift-reviews` 均通过
`POST /v1/actions/{action}` 调用；`create-drift-review` 以请求体内的 `review_id`
作为业务编号幂等键，同编号重试返回冻结报告且不新增复核。字段、判定规则与边界
（封存场次排除、迟到记录不覆盖原结果、2 万条反馈回读 ≤ 2 秒）见
[跨场次漂移复核说明](REVIEW.md) 与 [HTTP 样例](../examples/review.http)。
