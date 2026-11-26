# HIL 单机消息中间件

面向硬件在环测试台的 TypeScript/Node.js 单机消息中间件。支持：

- 每轮试验前登记信号源；
- 仿真器并发发布带逻辑时刻的事件，允许乱序补交；
- 信号源声明 `logicalTime` 及以前事件已发齐（watermark）；
- 信号源宣布本轮结束，或只结束该信号源；
- 拒绝与已生效 watermark/结束声明冲突的发布，也拒绝 watermark 回退；
- 控制器、记录器分别创建订阅并选择信号源，从本轮起点独立分页；
- 只交付所选**未结束源共同发齐**的时间前缀；已结束源不再参与最小值限制；
- 所有订阅使用同一个稳定排序键 `(logicalTime, sequence)`，同刻事件相对顺序一致；
- 离线期间继续发布，积压持久保留；
- 服务端签发 HMAC 凭据，按前缀累积确认；凭据绑定原订阅，重启后仍可验证和使用；
- SQLite/WAL 持久化，`synchronous=FULL`，已成功提交的发布、声明和确认可抗 `SIGKILL`/断电式进程终止；
- 固定页读取和进度推进只访问所选源的索引区间及一页数据，不扫描、不搬运十万级积压。

## 1. 环境与安装

需要 Node.js `>= 22.13`（开发验证版本为 v22.23.4）。SQLite 使用 Node 内置的 `node:sqlite`，没有第三方运行时依赖；开发依赖只有 TypeScript 和 Node 类型。

```bash
npm install
```

## 2. 80 秒内的本地验证命令

依赖装好后执行：

```bash
npm run verify
```

该命令会先编译，然后运行 `dist/verify.js`。本仓库当前环境实测整条命令约 5 秒，远低于 80 秒。验证内容包括：

1. 构造本地 **100,000 条**积压：50,000 条属于未选中的信号源，50,000 条高于 watermark、暂不可投递；
2. 连续读取固定大小页，检查结果正确、耗时和 SQLite 索引计划；
3. 推进 watermark、使用凭据确认，检查这些操作不扫描整段积压；
4. 检查冲突发布、watermark 回退、源结束、整轮结束；
5. 创建不同信号源集合、不同页大小的订阅，比较全局顺序和子集顺序；
6. 实际 spawn HTTP 服务，`SIGKILL` 强杀后用同一个 SQLite 数据目录重启；
7. 验证已确认位置继续、未确认页重投、重启前签发但未使用的凭据仍可确认。

成功结尾类似：

```text
✅ RESULT: 51 checks passed in 0.50s.
The middleware API, conflict rules, ordering, durability and 100k-row bounded reads were verified.
```

如果希望从干净依赖一条命令完成，也可以：

```bash
npm ci && npm run verify
```

## 3. 启动服务

```bash
npm start
```

默认监听 `http://127.0.0.1:8787`，数据库默认写入 `./data/middleware.sqlite`。

可通过环境变量覆盖：

```bash
HOST=0.0.0.0 PORT=9000 DATA_DIR=/var/lib/hil-middleware npm start
# 或直接指定 SQLite 文件
DB_PATH=/absolute/path/hil.sqlite PORT=9000 npm start
```

`npm start` 已带 `--experimental-sqlite` 和 `--no-warnings`。SQLite 使用 WAL 模式；运行时除 `.sqlite` 外还可能看到 `-wal`、`-shm` 文件，这是正常的。

## 4. 核心语义

### 4.1 可交付前缀

对于一个订阅选中的每个源：

- 源已结束：视为 horizon 为 `+∞`，不限制前缀；
- 源未结束且没有 watermark：订阅被阻塞，暂时不交付；
- 源未结束且 watermark 为 `w_i`：该源发齐到 `w_i`。

因此订阅的 horizon 为：

```text
H = min(w_i | i 是所选且未结束的源)
```

若所有所选源都已结束，或整轮已结束，则 `H = +∞`。读取只返回 `logicalTime <= H` 的事件。

### 4.2 顺序

事件按以下键排序：

```text
(logicalTime ASC, sequence ASC)
```

`sequence` 是 SQLite 全局自增主键。即使多个仿真器并发提交、事件乱序到达，所有订阅对同一事件集合都得到相同的 `(logicalTime, sequence)` 顺序。

### 4.3 读取、确认和重投

- 不传 `pageToken` 时，读取位置是持久化的 ack 位置；没有 ack 则从本轮起点开始。
- 因此崩溃/断线恢复后直接调用 read，会从已确认位置继续，未确认部分会重投。
- 连续翻页可传上一页返回的 `nextPageToken`。
- 每页最后一个事件会产生 `ackCredential`。确认该凭据等于累积确认到该页末尾前缀。
- 凭据是带 HMAC-SHA256 签名的不透明 token，包含 `subscriptionId` 和末尾游标；用于其他订阅会返回 `403 CREDENTIAL_SUBSCRIPTION_MISMATCH`。
- 签名密钥生成后保存在 SQLite `meta` 表，所以重启前收到、未使用的凭据重启后仍有效。
- 重复确认旧凭据是安全的幂等 no-op，不会把 ack 位置向后退。

## 5. HTTP 接口

所有请求和响应均为 `application/json`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/` | 接口清单 |
| POST | `/v1/rounds` | 创建轮次，可同时登记 `sources`，可传 `autoStart:true` |
| GET | `/v1/rounds` | 列出轮次 |
| GET | `/v1/rounds/:roundId` | 查询轮次和信号源 |
| POST | `/v1/rounds/:roundId/sources` | 开试前登记一个或多个信号源 |
| POST | `/v1/rounds/:roundId/start` | 开始本轮；开始后关闭源登记 |
| POST | `/v1/rounds/:roundId/end` | 操作员接口：结束整轮 |
| POST | `/v1/rounds/:roundId/events` | 发布事件 |
| POST | `/v1/rounds/:roundId/sources/:sourceId/watermark` | 声明 `logicalTime` 及以前已发齐 |
| POST | `/v1/rounds/:roundId/sources/:sourceId/end` | 结束该信号源；之后它不再限制订阅前缀 |
| POST | `/v1/rounds/:roundId/sources/:sourceId/round-end` | 由该信号源宣布整轮结束 |
| POST | `/v1/rounds/:roundId/subscriptions` | 创建控制器/记录器订阅并选择源 |
| GET | `/v1/subscriptions/:subscriptionId` | 查询订阅和持久 ack 位置 |
| POST | `/v1/subscriptions/:subscriptionId/read` | 读固定大小一页 |
| POST | `/v1/subscriptions/:subscriptionId/ack` | 用 `ackCredential` 累积确认前缀 |

### 5.1 完整 curl 示例

```bash
BASE=http://127.0.0.1:8787

# 1. 创建轮次并登记两个信号源
curl -sS -X POST "$BASE/v1/rounds" \
  -H 'content-type: application/json' \
  -d '{
    "roundId": "round-demo",
    "sources": [
      {"sourceId": "ecu", "name": "发动机 ECU"},
      {"sourceId": "imu", "name": "IMU"}
    ]
  }'

# 2. 开始试验
curl -sS -X POST "$BASE/v1/rounds/round-demo/start"

# 3. 并发/乱序发布；logicalTime 是非负安全整数
curl -sS -X POST "$BASE/v1/rounds/round-demo/events" \
  -H 'content-type: application/json' \
  -d '{"sourceId":"ecu","logicalTime":2,"payload":{"rpm":3100}}'

curl -sS -X POST "$BASE/v1/rounds/round-demo/events" \
  -H 'content-type: application/json' \
  -d '{"sourceId":"imu","logicalTime":1,"payload":{"yawRate":0.4}}'

# 可选 idempotencyKey，用于安全重试
curl -sS -X POST "$BASE/v1/rounds/round-demo/events" \
  -H 'content-type: application/json' \
  -d '{"sourceId":"ecu","logicalTime":1,"idempotencyKey":"ecu-1","payload":{"rpm":1200}}'

# 4. 两个源都声明到 logicalTime=2 已发齐
curl -sS -X POST "$BASE/v1/rounds/round-demo/sources/ecu/watermark" \
  -H 'content-type: application/json' \
  -d '{"logicalTime":2}'

curl -sS -X POST "$BASE/v1/rounds/round-demo/sources/imu/watermark" \
  -H 'content-type: application/json' \
  -d '{"logicalTime":2}'

# 此时补交 logicalTime<=2 会被拒绝：
# PUBLISH_CONFLICTS_WITH_WATERMARK

# 5. 控制器和记录器分别选择源
curl -sS -X POST "$BASE/v1/rounds/round-demo/subscriptions" \
  -H 'content-type: application/json' \
  -d '{"subscriptionId":"controller-1","name":"controller","sourceIds":["ecu","imu"]}'

curl -sS -X POST "$BASE/v1/rounds/round-demo/subscriptions" \
  -H 'content-type: application/json' \
  -d '{"subscriptionId":"recorder-1","name":"recorder","sourceIds":["ecu","imu"]}'

# 6. 从起点读一页
READ_JSON=$(curl -sS -X POST "$BASE/v1/subscriptions/controller-1/read" \
  -H 'content-type: application/json' \
  -d '{"pageSize":100}')

echo "$READ_JSON"

# 7. 取出本页凭据并累积确认
CREDENTIAL=$(printf '%s' "$READ_JSON" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>console.log(JSON.parse(s).ackCredential))")

curl -sS -X POST "$BASE/v1/subscriptions/controller-1/ack" \
  -H 'content-type: application/json' \
  -d "{\"credential\":\"$CREDENTIAL\"}"
```

翻页时在 read body 中加入上一页的 `nextPageToken`：

```json
{ "pageSize": 100, "pageToken": "上一页返回的 nextPageToken" }
```

崩溃或断线恢复后，不带 `pageToken` 调 read，即可从最后持久确认位置读取；未确认事件会再次投递。

### 5.2 结束语义

只结束一个源：

```bash
curl -sS -X POST "$BASE/v1/rounds/round-demo/sources/imu/end"
```

此后 IMU 被视为 horizon 无界，不再拉低所选订阅的共同前缀；再向 IMU 发布会得到 `409 SOURCE_ENDED`。

由信号源宣布整轮结束：

```bash
curl -sS -X POST "$BASE/v1/rounds/round-demo/sources/ecu/round-end"
```

整轮结束后所有源不再限制前缀，同时任何新发布会得到 `409 ROUND_ENDED`。

## 6. 错误码

| HTTP | code | 含义 |
| ---: | --- | --- |
| 400 | `INVALID_JSON` / `INVALID_BODY` / `INVALID_FIELD` | 请求格式或字段不合法 |
| 400 | `INVALID_LOGICAL_TIME` | 逻辑时刻不是非负安全整数 |
| 400/403 | `INVALID_TOKEN*` / `CREDENTIAL_SUBSCRIPTION_MISMATCH` | token 非法或不属于当前订阅 |
| 404 | `ROUND_NOT_FOUND` / `SOURCE_NOT_FOUND` / `SUBSCRIPTION_NOT_FOUND` | 资源不存在 |
| 409 | `REGISTRATION_CLOSED` | 轮次开始后才登记源 |
| 409 | `ROUND_NOT_STARTED` / `ROUND_ENDED` | 轮次状态不允许操作 |
| 409 | `PUBLISH_CONFLICTS_WITH_WATERMARK` | 发布时刻已被有效 watermark 覆盖 |
| 409 | `WATERMARK_REGRESSION` | 尝试把 watermark 调低 |
| 409 | `SOURCE_ENDED` | 源已结束后继续发布或声明 watermark |
| 409 | `IDEMPOTENCY_KEY_CONFLICT` | 同一 key 用于不同内容 |

## 7. 十万级积压下的复杂度

核心索引：

```sql
CREATE INDEX idx_events_source_cursor
ON events(round_id, source_id, ts, id);
```

读一页时，服务对订阅选中的每个源执行一次索引范围查询，每源最多取 `pageSize + 1` 行；多出的一行用于判断 `hasMore`。随后在内存中合并最多 `sourceCount * (pageSize + 1)` 个候选。

因此：

- 时间复杂度约为 `O(S·K·log(SK))` 的有界合并/排序，加每源 `O(log N)` 索引定位；
- 实际处理行数受所选源数 `S` 和页大小 `K` 约束；
- 不查询未选中的源；
- 不扫描高于 horizon 的不可投递事件；
- watermark、ack 是主键/唯一行更新，成本为索引查找；
- 不需要把积压从一个队列搬运到另一个队列。

验证脚本输出的真实查询计划为：

```text
SEARCH events USING INDEX idx_events_source_cursor
(round_id=? AND source_id=? AND ts>? AND ts<?)
```

## 8. 代码结构

```text
src/
  server.ts       # Node HTTP 接口和路由
  middleware.ts   # 轮次、watermark、订阅 horizon、分页、凭据逻辑
  store.ts        # node:sqlite schema、持久化事务和索引查询
  tokens.ts       # HMAC 分页 token / ack 凭据
  errors.ts       # 带 HTTP 状态和错误码的异常
  verify.ts       # 100k 积压、API、顺序、SIGKILL 恢复端到端验证
```
