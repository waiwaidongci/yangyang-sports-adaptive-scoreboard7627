# 跨场次可读漂移复核

轮椅竞速场地的播报反馈按发布代际（epoch）汇总，回答“当前版本下看板表现如何”。
运营还需要一个**跨场次（race session）的漂移复核**：把多场比赛的曝光与反馈按时间归到场次，
给出异常看板、对照基线和可播范围，并把每次复核固化为可按原编号回看的记录。

实现位于 [`service/domain/review.py`](../service/domain/review.py)（`service/domain/drift.py`
为等价导入入口），所有动作同时通过 CLI 子命令和 HTTP `POST /v1/actions/<action>` 暴露。
可直接运行的完整故事见 [`examples/review_walkthrough.py`](../examples/review_walkthrough.py)，
HTTP 请求样例见 [`examples/review.http`](../examples/review.http)。

## 要解决的四类误判

| 现象 | 旧做法的问题 | 本复核的处理 |
| --- | --- | --- |
| 样本少而表现相同的看板连续被判差 | 小样本被悲观先验或绝对分数线放大 | 判定需要至少 `min_labeled` 条已标注反馈；场次率向对照基线做贝叶斯收缩；两比例 z 检验随样本量自然变弱，不足时只给 `watch/insufficient_sample`，绝不列入异常 |
| 换等值分制后名单又变 | 阈值绑定某个具体分制的绝对刻度 |  verdict 只消费 `announcement_read`/`announcement_delayed` 二值标签、[0,1] 概率差（bp）和排名；任何对展示分的单调重标度都不改变名单 |
| 只看最近一场：恢复的看板能复播，但漏掉缓慢漂移 | 单场阈值看不到斜率 | 保留每场成熟点的加权趋势（WLS 斜率 + 首尾落差），连续多场持续下滑且最新平滑率跌出可播带时判 `slow_drift` |
| 合并全部历史：已恢复看板继续停播 | 等权池化让旧坏记录永久主导 | 最新成熟场次回到可播带且样本达标时判 `recovered`，准予复播；历史累计偏差仍保留在 `contrast` 与 `headline` 中供运营核对，但不再决定停播 |

## 概念与数据边界

- **场次（session）**：运营登记的、同一 `scope` 下互不重叠的半开时间窗
  `[started_at, ended_at)`，使用与回执相同的整数秒时间基。一条曝光回执
  （`dispatch_receipt.at`）按 `scope` 与时间窗唯一归入一个场次；反馈是否可见按
  `outcome.received <= as_of` 过滤，与 `read-feedback-summary` 的口径一致。
- **封存（seal）**：场次可执行 `seal-broadcast-session` 封存（幂等）。封存场次
  **不能进入任何新复核**：显式点名时它出现在 `excluded_sessions`（`reason:"sealed"`），
  其回执与反馈不进入任何看板统计；未显式给 `sessions` 时，默认只取该 scope 下全部
  未封存场次，封存场次同样在 `excluded_sessions` 中列出。
- **复核编号（review_id）**：复核是带编号的不可变产物，存入 `drift_review`，
  `report` 为创建时序列化的完整 JSON。
  - 同一 `review_id` 重试：返回首次冻结的报告，响应 `created:false`，**不新增复核**；
    同编号但输入摘要不同返回 `409 review_conflict`。并发同编号重试在
    `BEGIN IMMEDIATE` 事务下也只产生一行。
  - 旧复核始终用原编号经 `read-drift-review` 回看，该动作只读取冻结 JSON，
    **绝不重算**；场次事后封存、新反馈迟到都不影响已存报告。
  - 迟到记录不能覆盖原结果：复核在创建时冻结 `as_of` 截止口径与全部计算结果；
    之后到达的反馈（包括绕过动作窗口直接入库的迟到记录）只影响之后用**新编号**
    创建的复核。要纳入新证据，使用新的 `review_id` 再跑一次。
- **性能**：证据回读是一条按 `(scope, at)` 索引的集合聚合 SQL（场次 × 回执 × 反馈），
  2 万条反馈的复核创建在本机约 25 ms，验收阈值为 2 秒（见
  `tests/test_review.py::PerformanceTests`）。

## 动作一览

| 动作 | 输入关键字段 | 说明 |
| --- | --- | --- |
| `register-broadcast-session` | `session_id`, `scope`, `name`, `started_at`, `ended_at`, 可选 `at` | 登记场次；同编号同内容重试返回 `registered:false`；同编号不同边界 `409 session_conflict`；同窗重叠 `409 session_overlap` |
| `seal-broadcast-session` | `session_id`, `at` | 封存场次，重复封存 `changed:false`；未知场次 `404 unknown_session` |
| `list-broadcast-sessions` | `scope` | 按开始时间列出场次及封存状态 |
| `create-drift-review` | `review_id`, `scope`, `as_of`；可选 `sessions`、`baseline` 与下列策略参数 | 计算并冻结复核；同编号幂等 |
| `read-drift-review` | `review_id` | 按原编号返回 `{"review": <冻结报告>}`；未知编号 `404 unknown_review` |
| `list-drift-reviews` | 可选 `scope`, `limit`(1–100) | 列最近复核的编号、时间与名单摘要 |

命名别名（同一处理函数与同一存储）：`register-session`、`seal-session`、
`list-sessions`、`run-drift-review`、`review-drift`、`create-review`、
`read-review`、`get-drift-review`。

`create-drift-review` 的策略参数（均有默认值，越界返回 422）：

| 参数 | 默认 | 范围 | 含义 |
| --- | --- | --- | --- |
| `min_labeled` | 3 | 1–500 | 看板跨场次累计已标注反馈达到该数才给出 `stable/recovered/suspended` 定论，否则 `watch/insufficient_sample` |
| `session_min` | 2 | 1–100 | 单场已标注数达到该值才算“成熟场次”，参与趋势与最近恢复判定 |
| `prior_strength` | 4 | 0–100 | 向对照基线收缩的伪计数 κ |
| `gap_bp` | 1500 | 0–9000 | 相对基线的有意义缺口（基点，1500 = 15 个百分点） |
| `trend_bp` | 500 | 0–50000 | 场次趋势斜率阈值（bp/场） |
| `drift_sessions` | 3 | 2–30 | 判定缓慢漂移所需的最少成熟场次数 |
| `baseline` | 活跃版本的 `baseline` | 合法标识 | 对照看板；其无标注时退化为全部看板的 peer-pool 率并标注 `source:"peer_pool"` |

## 判定算法（可读、可复核）

1. **聚合**：按场次 × 看板统计 `exposures / good(announcement_read) / bad(announcement_delayed)`，
   只计 `r.at <= as_of` 的曝光与 `o.received <= as_of` 可见的反馈。
2. **对照基线**：取活跃发布版本的 `baseline` 看板（可用请求覆盖）。基线率
   `p0 = good0/labeled0`，并以全看板池化率做 κ 收缩得到参考率 `base_ref`；
   同时给出 Wilson 95% 区间。报告的 `baseline` 段包含基线的逐场序列与头条说明。
3. **逐场序列**：每块看板在每个所选场次得到原始率、向 `base_ref` 收缩的平滑率
   `q_i = (g_i + κ·base_ref)/(n_i + κ)`、成熟标记与是否在可播带内。
4. **持续偏差**：累计样本达 `min_labeled`、基线样本也达标时，做两比例 pooled z 检验
   （看板差于基线为正）；`z >= 1.645`（单侧约 95%）且平滑/原始缺口 ≥ `gap_bp`
   才记 `persistent_underperformance`。小样本下 z 与缺口都无法成立。
5. **缓慢漂移**：对成熟场次的 `(场次序号, 原始率)` 做按标注数加权的最小二乘斜率；
   当成熟点 ≥ `drift_sessions`、斜率 ≤ `-trend_bp/10000`、首尾落差 ≥ `gap`、
   且最后一个成熟点平滑率低于可播下限 `floor = max(0, base_ref - gap)` 时，
   记 `slow_drift`。
6. **恢复复播**：最后一个场次成熟且其平滑率回到 `floor` 之上，且存在历史偏差信号时，
   判 `recovered`（而不是被池化旧差拖累为停播）；历史对照字段原样保留。
7. **结论分档**：
   - `suspended` → 进入 `anomalies` / `anomalous_boards`（异常看板）；
   - `recovered` / `stable` → 进入 `broadcastable`（可播范围名单，按平滑率排名）；
   - `watch` → `watch_boards`（证据不足或临界，需运营继续观察）。
   - `broadcast_range` 给出可播带 `{reference_rate, lower_rate, upper_rate:1.0, gap_bp}`，
     即“当前成熟场次平滑可读率不得低于基线减缺口”的可读范围。
8. **可读输出**：每个看板带中文 `headline`（含关键数字与判定理由）、`signals` 机器码、
   `rank`、`contrast`、`trend` 与完整 `session_series`；顶层 `conclusion` 用一句话
   汇总覆盖场次、反馈量、异常/可播/观察名单。

该复核是**运营决策产物**（与 `decision-preview` 一样为建议性），不改变
`choose-announcement-output` 的实时选板逻辑；运营依据冻结报告决定停播/复播与下一次
排程。需要纳入新证据时，以新编号创建下一期复核，历史编号永久可回看。

## CLI 操作示例

```sh
# 全新数据库（重复演示请换 --db 路径）
DB=state/review.sqlite3

# 1) 先有版本与反馈（可沿用 fixtures/demo.json 的前置流程，或运行 walkthrough）
python3 -m service --db "$DB" demo

# 2) 登记场次（时间窗使用与回执一致的整数秒）
python3 -m service --db "$DB" register-broadcast-session --json '{
  "session_id": "heat-0", "scope": "river-track", "name": "热身场",
  "started_at": 0, "ended_at": 500, "at": 0}'
python3 -m service --db "$DB" register-broadcast-session --json '{
  "session_id": "heat-1", "scope": "river-track", "name": "上午场",
  "started_at": 500, "ended_at": 1500, "at": 500}'
python3 -m service --db "$DB" register-broadcast-session --json '{
  "session_id": "heat-2", "scope": "river-track", "name": "下午场",
  "started_at": 1500, "ended_at": 2500, "at": 1500}'

# 3) 封存已经定稿的场次（封存后不会进入新复核，但旧复核仍按编号回看）
python3 -m service --db "$DB" seal-broadcast-session --json \
  '{"session_id":"heat-0","at":4600}'

# 4) 创建编号复核（省略 sessions 即覆盖该 scope 全部未封存场次）
python3 -m service --db "$DB" create-drift-review --json '{
  "review_id": "drift-2026-12-09-01",
  "scope": "river-track",
  "as_of": 5000,
  "sessions": ["heat-0", "heat-1", "heat-2"]
}'

# 5) 同编号重试：返回同一冻结报告，created=false，不新增复核
python3 -m service --db "$DB" create-drift-review --json '{
  "review_id": "drift-2026-12-09-01",
  "scope": "river-track",
  "as_of": 5000,
  "sessions": ["heat-0", "heat-1", "heat-2"]}'

# 6) 按原编号回看旧复核（不重算）
python3 -m service --db "$DB" read-drift-review --json \
  '{"review_id":"drift-2026-12-09-01"}'

# 7) 列出历史复核
python3 -m service --db "$DB" list-drift-reviews --json '{"scope":"river-track"}'
```

输出外层为 `{"result": {...}, "replayed": false}`；业务错误返回非零退出码与
`{"error":{"code":...,"message":...}}`，例如 `409 review_conflict`、
`404 unknown_review`、`422 invalid_action_input`。

## 程序化演示与测试

```sh
python3 examples/review_walkthrough.py          # 构造完整故事并打印冻结报告
python3 -m unittest tests.test_review -v       # 19 个回归测试
python3 -m pytest -q                           # 全量 93 个测试
```

`tests/test_review.py` 覆盖：三类误判场景、封存排除、同号幂等与并发只写一行、
迟到记录不覆盖冻结结果、重启后按原编号回看、参数校验、CLI/HTTP 契约，以及
20,000 条反馈回读 < 2 秒的性能预算。
