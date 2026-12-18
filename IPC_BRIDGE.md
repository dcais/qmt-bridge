# IPC Bridge 接口与部署说明

更新日期：2026-12-18。

`ipc_bridge` 是外部 Python FastAPI 服务，统一接收 Feed 和 Order HTTP 请求。
QMT 原生方法在 QMT 内的 `IPC_FEED`、`IPC_ORDER` 或第三可选统一策略 `IPC_UNIFIED`（`strategies/ipc_unified.py`）执行；数据库、订单状态、
幂等、恢复、对账及文件日志由外部服务负责。当前使用 Windows 命名管道。
原 `HTTP_FEED`、`HTTP_ORDER` 策略继续保留，是独立部署方式，仍为无认证策略；下文 Bearer Token 认证仅作用于统一 `ipc_bridge` HTTP 服务。

## 1. 启动与环境

外部 Python 要求 3.10+。在仓库根目录安装 `requirements-service.txt`，使用项目 `.venv`。
配置文件位于 `service/ipc_bridge/`：

- `.env.staging`：staging 环境，参考 `.env.staging.example`。
- `.env.prd`：prd 环境，参考 `.env.prd.example`。
- 真实环境文件被 Git 忽略；模板账户留空，需要填写。

```powershell
.\start_ipc_bridge.cmd staging
.\start_ipc_bridge.cmd prd
```

每条命令分别启动一个前台进程，按 Ctrl+C 停止。脚本使用项目虚拟环境，固定工作目录
为仓库根目录。它不会自动启动 QMT 策略，也不会初始化或迁移数据库。

直接启动等价命令：

```powershell
.\.venv\Scripts\python.exe -m service.ipc_bridge --env-file service/ipc_bridge/.env.staging
```

显式指定的文件不存在则报错，只读取选中的文件，不叠加默认 `.env`。
进程环境变量优先于文件；不传 `--env-file` 时读取工作目录下的 `.env`。

| 配置 | 含义 |
| --- | --- |
| `QMT_BRIDGE_HOST` | 默认 `127.0.0.1`；`0.0.0.0` 监听所有本机 IPv4 网卡 |
| `QMT_BRIDGE_PORT` | HTTP 端口，默认 `8888`；下方示例使用 staging 的 `7777` |
| `QMT_BRIDGE_ID` | 桥名，用于确定管道名称，默认 `default` |
| `QMT_BRIDGE_ORDER_TARGET` | 可选；声明式交易通道路由目标，默认 `legacy`（连旧 `IPC_ORDER` 管道 `.order`），支持 `unified:<worker_id>`（连 `IPC_UNIFIED` 独立管道 `.u.<worker_id>.order`；`worker_id` 匹配 `[A-Za-z0-9_-]{1,32}`） |
| `QMT_BRIDGE_FEED_TARGET` | 可选；声明式行情通道路由目标，默认 `legacy`（连旧 `IPC_FEED` 管道 `.feed`），支持 `unified:<worker_id>`（连 `IPC_UNIFIED` 独立管道 `.u.<worker_id>.feed`）。与 `ORDER_TARGET` 同时为 `unified:*` 时禁止仅大小写不同 |
| `QMT_BRIDGE_ACCOUNT_ID` | `IPC_ORDER` 交易通道绑定账户，建议字符串形式保留前导零；`IPC_FEED` 行情通道不校验此账户 |
| `QMT_BRIDGE_TOKEN` | **必填**；HTTP Bearer 认证令牌，至少 32 个可打印 ASCII 字符且不含空白字符 |
| `QMT_BRIDGE_METRICS_TOKEN` | 可选；专用于 `GET /metrics` 的只读 Bearer 令牌（非空时同样要求 ≥32 个可打印 ASCII 字符且不含空白字符）。配置后 `GET /metrics` 同时接受该只读令牌与主 `QMT_BRIDGE_TOKEN`，但任何其他业务接口或非 `GET` 请求使用 `QMT_BRIDGE_METRICS_TOKEN` 均严格返回 `401` |
| `QMT_BRIDGE_PG_HOST/PORT/DATABASE/USER/PASSWORD` | 外部 PostgreSQL 配置，固定 schema 为 `qmt_order` |
| `QMT_BRIDGE_REQUEST_TIMEOUT` | 普通 IPC 请求等待秒数，默认 `10` |
| `QMT_BRIDGE_DOWNLOAD_TIMEOUT` | 下载开始投递 IPC 后等待秒数，默认 `120` |
| `QMT_BRIDGE_TIMEOUT_KEEP_ALIVE` | HTTP Keep-Alive 空闲保持秒数（传给 Uvicorn `timeout_keep_alive`），默认 `10`（正整数） |
| `QMT_BRIDGE_AUTHORITY_LEASE_SECONDS` | 执行权本地租约时长（秒），默认 `10`（有限正数，上限 `300`；须满足 `lease >= 2 * check_interval`）。租约截止时间仍从发起 `check_executor()` 前的单调时钟 `began` 起算，慢 SQL 或阻塞查询消耗租约余量而不会顺延旧授权 |
| `QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS` | 执行权 PG 续期间隔（秒），默认 `1`（有限正数，上限 `300`；须满足 `lease >= 2 * check_interval`）。控制 `OrderBackground._authority()` 每次检查 `pg_locks` 后的等待间隔 |
| `QMT_BRIDGE_FEED_WORKERS` | 行情泳道（`feed`）工作线程数，默认 `32`（`1..128`） |
| `QMT_BRIDGE_FEED_MAX_IN_FLIGHT` | 行情泳道最大在途请求数，默认 `64`（`feed_workers..128`） |
| `QMT_BRIDGE_ORDER_COMMAND_WORKERS` | 交易命令泳道（`order_command`）工作线程数，默认 `16`（`1..128`） |
| `QMT_BRIDGE_ORDER_COMMAND_MAX_IN_FLIGHT` | 交易命令泳道最大在途请求数，默认 `128`（`order_command_workers..512`） |
| `QMT_BRIDGE_ORDER_IPC_READ_WORKERS` | 订单 IPC 只读查询泳道（`order_ipc_read`）工作线程数，默认 `8`（`1..64`） |
| `QMT_BRIDGE_ORDER_IPC_READ_MAX_IN_FLIGHT` | 订单 IPC 只读查询最大在途请求数与 Order IPC 低优在途上限，默认 `8`（`order_ipc_read_workers..64`，硬上限 `64`） |
| `QMT_BRIDGE_ORDER_DB_READ_WORKERS` | 订单 DB 只读查询泳道（`order_db_read`）工作线程数，默认 `8`（`1..64`） |
| `QMT_BRIDGE_ORDER_DB_READ_MAX_IN_FLIGHT` | 订单 DB 只读查询最大在途请求数，默认 `16`（`order_db_read_workers..128`） |
| `QMT_BRIDGE_LOG_DIRECTORY` | 日志目录；相对路径以启动工作目录为基准 |

数据库名、用户、密码三项必须同时设置；全部为空时只启用查询模式。
开启持久交易前须准备兼容的数据库结构，见 [IPC_ORDER.md](IPC_ORDER.md)。
不同环境使用各自端口、桥名、账户、独立令牌及数据库。单个 bridge 只启动一个 worker。

生成 256-bit 静态令牌命令：

```powershell
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

所有 HTTP 接口均强制要求 `Authorization: Bearer <token>` 请求头（包括 `/health`、未知路径及不支持的 HTTP 动词）；不支持通过 URL 参数、Cookie 或请求体传令牌，禁止重复 `Authorization` 头。建议不同环境（如 staging 与 prd）使用不同令牌，并仅在可信网络与可控权限下保存 `.env` 文件。

人工轮换令牌步骤：

1. 使用上述命令生成新令牌。
2. 更新对应环境文件（`.env.staging` / `.env.prd` / `.env`）中的 `QMT_BRIDGE_TOKEN`。
3. 在客户端同步更新新令牌（或切换窗口内配合短暂维护）。
4. 重启对应 `ipc_bridge` 进程使新令牌生效（重启后旧令牌立即返回 `401`）。

启动顺序：外部 bridge → QMT 的 IPC_FEED 与 IPC_ORDER → 检查 `/health` → 客户端。
- `IPC_ORDER` 的 `bridge_id` 与 `account_id` 必须与选定环境（`QMT_BRIDGE_ID`、`QMT_BRIDGE_ACCOUNT_ID`）严格一致，可在 QMT 参数设置中填写；所有交易命令以及资金/持仓查询（`account`、`positions`、`account_evidence_v1`、`positions_evidence_v1`）均严格通过 `IPC_ORDER` 通道执行，绝不走 `IPC_FEED`。
- `IPC_FEED` 仅需 `bridge_id` 与选定环境（`QMT_BRIDGE_ID`）一致，**不要求也不校验 `account_id`**（参数面板可留空、省略或填写任意值，且不调用 `set_account`）。可将 `IPC_FEED` 独立部署在同一台 Windows 宿主机的第二个纯行情 QMT 进程中，与主交易 QMT 进程（`IPC_ORDER`）物理隔离，避免慢行情阻塞交易线程；独立行情 QMT、主交易 QMT 与外部 `ipc_bridge` 必须运行在同一台 Windows 的**同一登录用户会话**下（受本地命名管道同用户 SID DACL 与会话边界约束）。
- 平滑升级兼容：新版外部 Bridge 的 `feed` 通道对已运行的旧版 `ipc_feed.py` 保持握手向后兼容（先升级外部 Bridge，再按需更新或迁移 `IPC_FEED` 到独立行情 QMT）。
- 第三可选策略 `IPC_UNIFIED`（`strategies/ipc_unified.py`）支持 4 种声明式拓扑（`QMT_BRIDGE_ORDER_TARGET` / `QMT_BRIDGE_FEED_TARGET`）：
  1. **`dual`（默认）**：双端 `legacy`，沿用老 `IPC_ORDER` + `IPC_FEED`，零变更；
  2. **`unified_single`**：双端 `unified:u1`，单 QMT 跑 1 个 `IPC_UNIFIED(worker_id=u1, order_enabled=True)`，享有 P0–P4 有界公平调度与重行情微切片；
  3. **`unified_split`（双 QMT 物理隔离 + 秒级降级）**：`ORDER_TARGET=unified:B` + `FEED_TARGET=unified:A`，QMT-A 跑 `IPC_UNIFIED(worker_id=A, order_enabled=False)`（零账户/零回调，纯 P3 > P4 公平调度），QMT-B 跑 `IPC_UNIFIED(worker_id=B, order_enabled=True)`（未路由的 `.u.B.feed` 以 250ms 低频退避待命）。若 A 故障，仅改 `QMT_BRIDGE_FEED_TARGET=unified:B` 重启 Bridge，B 在 `<=250ms` 内自动无缝接管行情降级为 `unified_single`；
  4. **`hybrid`（灰度迁移）**：如 `ORDER_TARGET=legacy` + `FEED_TARGET=unified:A`，不停老 `IPC_ORDER` 即可平滑灰度迁移行情。
- **交易单活与同 QMT 灰度规程**：任何时刻同一账户只能存在 1 个 `ipc_bridge` 实例且仅打开 1 条 `order_link`。切换 `QMT_BRIDGE_ORDER_TARGET` 须在无在途下单窗口重启 `ipc_bridge`；若将 `ORDER_TARGET` 切换至同 QMT 内已预先挂载的备用交易策略，须先停止并重启目标策略以获得干净 `boot_id` 与 `gap=False`，切流确认后及时停止退役的旧策略。
策略参数修改后停止并重新运行。切换方案前停止同一账户原有的订单执行器。

## 2. HTTP 约定

统一地址 `http://主机:端口/{method}`，没有 `/feed`、`/order` 前缀。
`/order` 本身是查询单个订单的方法，不是路由前缀。
成功时直接返回 JSON，无额外 `data` 包装；所有请求须携带 `Authorization: Bearer <token>` 请求头，认证失败时统一返回 `401` 及响应头 `WWW-Authenticate: Bearer`，错误格式为：

```json
{"error":{"code":"UNAUTHORIZED","message":"Invalid or missing authentication token"}}
```

其它业务或参数错误格式同样使用 `{"error":{"code":"...","message":"..."}}`：

```json
{"error":{"code":"INVALID_PARAMS","message":"错误说明"}}
```

GET 使用 query 参数；POST 使用 UTF-8 JSON object，请求体最大 1 MiB。
GET 重复参数可表示数组。POST Feed 以 JSON 为准，不合并 query；POST Order 不接受 query。
目前不提供 `/docs`、`/redoc` 或 `/openapi.json`。

| HTTP 状态 | 含义 |
| --- | --- |
| 200 | 查询成功，或交易命令同幂等键、同内容重放 |
| 202 | 下载进入内存队列，或交易命令已持久化受理；不代表原生操作成功 |
| 400 / 404 / 405 / 413 | 参数无效 / 方法不存在 / HTTP 动词不支持 / 请求体过大 |
| 401 | 认证令牌缺失、格式无效或校验失败（附带 `WWW-Authenticate: Bearer`） |
| 409 | 幂等键相同但内容冲突等业务冲突 |
| 422 | 业务校验失败等不可执行请求 |
| 429 | 有界队列或并发受理容量已满：`COMMAND_CAPACITY_EXCEEDED`（交易命令泳道满）、`QUERY_CAPACITY_EXCEEDED`（订单 DB/IPC 只读查询泳道或 Order IPC 低优配额/低优发送队列满）、`QUEUE_FULL`（行情泳道满、下载队列满或 IPC 总容量满） |
| 501 | 当前不支持的能力，例如历史交易查询 |
| 503 / 504 | 执行端或数据库不可用等 / 等待 QMT 结果超时 |

## 3. 接口索引

详细参数、字段限制和响应结构分别见 [IPC_FEED.md](IPC_FEED.md) 与
[IPC_ORDER.md](IPC_ORDER.md)。下列名称均直接拼在根路径。

| 分组 | 方法 | 动词 |
| --- | --- | --- |
| 健康 | `health` | GET，无参数 |
| 监控指标 | `metrics` | GET，无参数；返回 Prometheus 文本格式（`Cache-Control: no-store`） |
| 板块与日历 | `get_sector_list`、`get_stock_list_in_sector`、`get_trading_dates` | GET / POST |
| 证券资料 | `get_instrument_detail`、`get_instrument_details` | GET / POST |
| 复权及权重 | `get_divid_factors`、`get_divid_factors_batch`、`get_weight_in_index`、`get_weights_in_index` | GET / POST |
| 行情 | `get_full_tick`、`get_market_data_ex` | GET / POST |
| 历史资料 | `get_his_index_data`、`get_his_contract_list`、`get_longhubang` | GET / POST |
| 财务 | `get_financial_data` | GET / POST |
| 下载 | `download_history_data` | POST |
| 下载状态 | `get_download_status` | GET / POST |
| 账户与持仓 | `account`、`positions`、`account_evidence_v1`、`positions_evidence_v1` | GET / POST |
| 算法配置 | `get_smart_algo_param` | GET / POST |
| 历史能力 | `history_capabilities`、`get_history_trade_detail_data` | GET；历史查询当前不支持 |
| 交易命令 | `submit_order`、`cancel_order` | POST |
| 订单查询 | `order`、`orders`、`order_events`、`capabilities` | GET |
| 交易证据 | `order_events_evidence_v1`、`recovery_evidence_v1`、`order_fee_evidence_v1` | GET |

重名接口使用统一语义：`account` 使用 ORDER 账户对象的原生 `m_` 字段；
`health` 使用 ORDER 顶层状态，并增加 `feed`、`order`、`bridge` 及外部日志状态。
查询账户参数为 `accountId`，策略配置与交易命令字段为 `account_id`，不要混淆。

## 4. Windows curl 示例

PowerShell 使用 `curl.exe`，避免旧版本 PowerShell 的 `curl` 别名。
同机使用 `127.0.0.1`；远程调用替换为 bridge 所在主机的可达 IP。

```powershell
# 先在当前会话设置令牌（不要将真实令牌写入脚本或日志）
$env:QMT_BRIDGE_TOKEN = "<your-qmt-bridge-token>"

# 健康、账户、持仓（只读）
curl.exe -H "Authorization: Bearer $env:QMT_BRIDGE_TOKEN" "http://127.0.0.1:7777/health"
curl.exe -H "Authorization: Bearer $env:QMT_BRIDGE_TOKEN" "http://127.0.0.1:7777/account"
curl.exe -H "Authorization: Bearer $env:QMT_BRIDGE_TOKEN" "http://127.0.0.1:7777/positions"

# 中兴通讯最近 100 根日线，不复权
curl.exe -G -H "Authorization: Bearer $env:QMT_BRIDGE_TOKEN" "http://127.0.0.1:7777/get_market_data_ex" --data-urlencode "stock_code=000063.SZ" --data-urlencode "period=1d" --data-urlencode "count=100" --data-urlencode "dividend_type=none" --data-urlencode "subscribe=false"

# 下载指定区间日线
$body = '{"stockcode":"000063.SZ","period":"1d","startTime":"20260101","endTime":"20261009"}'
$body | curl.exe -X POST "http://127.0.0.1:7777/download_history_data" -H "Authorization: Bearer $env:QMT_BRIDGE_TOKEN" -H "Content-Type: application/json" --data-binary "@-"

# 替换返回的 task_id 后查询状态
curl.exe -G -H "Authorization: Bearer $env:QMT_BRIDGE_TOKEN" "http://127.0.0.1:7777/get_download_status" --data-urlencode "task_id=返回的task_id"
```

日线 `period=1d`；`dividend_type=front` 表示前复权，`none` 表示不复权。
行情查询读取 QMT 已有数据，`subscribe=false` 不自动补下载。
下载状态为 `queued/running/completed/failed`；`completed` 只表示原生函数返回，
不证明指定区间覆盖完整，需回读检查。下载任务保存在外部进程内存中，重启后不保留。
交易命令输入及幂等键示例见 [IPC_ORDER.md](IPC_ORDER.md)，不要把示例当作连通性测试执行。

## 5. 健康与交易状态

`GET /metrics` 为 Prometheus / OpenMetrics 只读指标端点：

- 仅接受 `GET` 且无 query 参数（其他动词返回 `405`，携带 query 参数返回 `400`），响应头固定携带 `Cache-Control: no-store`。
- 走 `control` 泳道事件循环直通，仅采集进程内纯内存状态快照（零 `admission_lock`、零 PostgreSQL 查询、零 IPC RPC），即使业务泳道饱和或下单锁被占用也能快速返回。
- 推荐为 Prometheus 配置独立只读令牌 `QMT_BRIDGE_METRICS_TOKEN`（最小权限，仅放行 `GET /metrics`，其余接口一律 `401`）；未配置时复用 `QMT_BRIDGE_TOKEN`。
- **远程 IIS / ARR 反代穿透检查（如 prd `https://<host>:8888 -> http://127.0.0.1:8889`）**：确认 URL Rewrite 规则覆盖 `/metrics`（例如全路径 `(.*)` → `http://127.0.0.1:8889/{R:1}`），保留 `Authorization` 请求头，不对 `Cache-Control: no-store` 做输出缓存，并建议保持 gzip 压缩开启以降低公网抓取带宽。

`GET /health` 返回 200 只代表成功取得状态快照。应进一步检查：

- `bridge.id` 是否为目标环境，`bridge.lifecycle` 是否为 `RUNNING`；`bridge.topology` 反映 7 态活跃拓扑（`disconnected` / `partial` / `dual` / `unified_single` / `unified_split` / `hybrid` / `mixed_conflict`），同时暴露脱敏 `order_target`、`feed_target`、`order_worker_id`、`feed_worker_id`。
- `feed.ready`、`order.ready` 是否为 true。
- 交易需要 `database_available`、`executor_owned`、`recovery_complete`、`accepting_orders` 等状态满足要求。
- 执行权续期依赖 PostgreSQL 会话级 `pg_try_advisory_lock` 与落库 `executor_epoch` 校验；本地租约时长由 `QMT_BRIDGE_AUTHORITY_LEASE_SECONDS`（默认 `10` 秒）控制、PG 续期间隔由 `QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS`（默认 `1` 秒）控制（强制约束 `lease >= 2 * check_interval`，启动与运行时均严格 fail-closed 校验）。每次续期的租约截止时间严格从 `check_executor()` 发起前起算，阻塞 SQL 不会延长旧授权；`/health` 的 `authority_remaining_ms` 与 `/metrics` 的 `qmt_bridge_authority_remaining_seconds` 实时反映剩余本地租约时间。
- `feed/order.pending_requests` 为正在等待结果的 IPC 请求数；`order.pending_low_requests` 与 `order.low_priority_max_pending` 为 Order 通道当前低优只读查询在途数与配额上限。
- `executors` 展示 `order_command`、`order_ipc_read`、`order_db_read`、`feed` 四个有界泳道的 `max_workers`、`capacity`、`active`、`queued`、`rejected` 实时指标。
- `logging.dropped`、`logging.write_errors` 为外部日志丢弃与写入失败计数。

HTTP 202 的交易受理是数据库事务提交，不是 QMT 已接单或已成交。
重试须沿用原 `client_order_id` / `cancel_request_id`；同键不同内容报冲突。
原生调用后断线或超时可能已经产生操作，不确定状态依靠订单、任务和成交事实对账，
不会自动重新下单。当前对账只覆盖当日，不保证补齐跨日历史。

## 6. 排队、隔离、超时与日志

HTTP 入口按业务性质划分为四个独立有界线程池泳道加事件循环直通层，避免慢行情或密集只读查询拖垮交易命令与健康检查：

- **`control`（事件循环直通）**：`health`、`metrics`、`get_download_status`、`history_capabilities`（本地直接返回静态能力字典，不发 IPC）以及未知方法/非法动词快速错误，不占用业务线程池。`GET /metrics` 仅读取内存快照，不获取 `admission_lock`、不查 PostgreSQL、不发 IPC RPC，成功日志降级为 `DEBUG`。
- **`order_command`**（默认 16 线程 / 容量 128）：`POST /submit_order`、`POST /cancel_order`，超限返回 `429 COMMAND_CAPACITY_EXCEEDED`。
- **`order_db_read`**（默认 8 线程 / 容量 16）：`order`、`orders`、`order_events`、`order_events_evidence_v1`、`order_events_compact_v1`、`order_event_source_v1`、`recovery_evidence_v1`、`order_fee_evidence_v1`，超限返回 `429 QUERY_CAPACITY_EXCEEDED`。
- **`order_ipc_read`**（默认 8 线程 / 容量 8）：`account`、`positions`、`account_evidence_v1`、`positions_evidence_v1`、`get_smart_algo_param`、`capabilities`（同 `session_id` 会话级缓存，减少重复 IPC）、`get_history_trade_detail_data`，超限返回 `429 QUERY_CAPACITY_EXCEEDED`。
- **`feed`**（默认 32 线程 / 容量 64）：其余全部 `FEED_METHODS`（含 `download_history_data` 及 15 个行情/数据查询接口），超限返回 `429 QUEUE_FULL`。

泳道在客户端断开（`asyncio.CancelledError`）时不会提前释放仍在工作线程内阻塞的配额，直到工作线程执行结束才归还，防止并发超发。

Feed、Order 各有独立管道和发送队列，每个通道最多 128 个等待结果的请求。Order 通道进一步对高/低优先级进行防挤占隔离：
交易执行（`order.submit`、`order.cancel_action`、`order.prepare_step`）、内部对账（`order.query`）与回调 `ack` 均走高优发送队列（容量 256）且不受只读配额限制；
外部只读 IPC 查询（`account`、`positions`、`*_evidence_v1`、`get_smart_algo_param`、`capabilities`、`get_history_trade_detail_data`）标记为低优，走独立低优发送队列（容量 64）并受 `order_ipc_read_max_in_flight`（默认 8，硬上限 64）限制，确保至少为高优交易与对账保留 64+ 在途槽位。发送泵每轮最多发送 32 帧，优先发送高优与 `ack`，每连续发送 16 帧高优后允许插发 1 帧低优以防饥饿。容量满时拒绝，不能视为无限队列。
同一通道以 request_id 匹配结果；批处理及业务调度意味着完成顺序不保证与 HTTP 到达顺序一致。交易命令先持久化，之后由订单调度器投递 IPC。

QMT 原生调用在各策略的定时回调中串行执行。`schedule_interval_ms` 默认 10，
`schedule_budget_ms` 默认 50；预算用于控制下一项是否开始，不会打断已开始的原生调用。
慢调用会阻塞同策略后续请求，两个独立通道也不保证 QMT 内部资源完全互不影响。

普通 IPC 超时默认 10 秒，包含 IPC 排队和执行等待，不包括所有 HTTP 入站调度时间。
未开始就过期的请求不会执行；已经进入原生调用的请求不能靠超时强制取消。
下载有独立后台队列，最多 64 个等待任务、一个下载 worker；默认 120 秒从投递 IPC 起算。

外部业务日志同时输出 console 与 UTF-8 文件 `order-YYYY-MM-DD.log`（上海日期）。
模板分别使用 `var/log/ipc_bridge/staging` 和 `var/log/ipc_bridge/prd`。
文件名沿用 ORDER 日志命名，但也包含 bridge 请求等业务日志；Uvicorn 自身日志输出 console。
QMT 两个策略只输出 console，不写应用文件、不连接数据库、不监听 HTTP。

## 7. 实现位置与构建

```text
service/ipc_bridge/            # 外部服务及独立的 QMT 策略源码
├── app.py                    # HTTP 路由与有界泳道分发
├── auth.py                   # Bearer Token 认证中间件与令牌校验
├── config.py                 # 外部配置
├── executors.py              # 四泳道有界线程池执行器（BoundedLane / BridgeExecutors）
├── metrics.py                # 零阻塞 Prometheus 指标注册表与内存快照 Collector
├── feed/                     # 行情请求、任务管理
├── order/                    # 订单业务、持久化、对账与外部日志
├── transport/
│   ├── pipe/client.py        # 外部连接与管道所有者
│   └── smem/                 # 预留共享内存，未实现、不可切换
├── qmt_runtime/              # 打包到策略，仅在 QMT 内执行
│   ├── entrypoint.py         # 共用参数、调度、回调与停止
│   ├── executor.py           # 共用有界内存执行器
│   ├── unified_scheduler.py  # IPC_UNIFIED P1-P4 有界公平调度器
│   ├── unified_executor.py   # IPC_UNIFIED 双通道单定时器运行时
│   ├── feed/                # 行情原生调用与角色入口
│   ├── order/               # 原生适配器、查询与角色入口
│   └── unified/             # 统一策略微切片行情执行器与入口
└── ipc_protocol/             # 双方共享，不依赖外部业务或 QMT 运行时
    ├── wire.py, winpipe.py   # 消息帧、Windows 管道与 LocalNamedMutex
    ├── feed_contracts.py     # 行情纯参数校验及错误
    └── order_common.py, order_queries.py  # 订单类型、调用诊断及纯查询契约
```

```powershell
python tools/build_ipc_strategies.py
python tools/build_ipc_strategies.py --check
```

生成 `strategies/ipc_feed.py`、`strategies/ipc_order.py` 与 `strategies/ipc_unified.py`，均为 GBK 单文件。
生成器将固定顺序的安全源文件直接合并为可读 Python，按源文件分节；不包含源码字符串、`exec` 或模块重建。
QMT 运行时不读取项目源文件，也不进行 HTTP、数据库或普通文件 I/O。
文件头的 `Last modified (Asia/Shanghai)` 仅在内容改变时更新，重复构建保持原文件，`--check` 忽略时间戳。
构建时检查 Python 3.6 语法、GBK 编码、禁用 I/O 与动态执行，以及不同源模块的全局名字冲突。
Feed 入口显式绑定 QMT 注入的全局 API；外部订单运行器必须注入 IPC 适配器，不能自行调用 QMT。
修改相关源模块后须重新构建并更新 QMT 中的策略；不要直接修改生成文件长期维护。
