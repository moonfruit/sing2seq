# 使用 sing-box 原生 API 观测流量

## 选择启动方式

- 用 sing2seq 启动内核时，使用 `run --collect`。原始日志走 stderr，连接和可选状态走 gRPC。采集器失败时保留代理和日志管道，在 stderr 报告原因并重试。
- 已经运行内核时，使用 `collect`。它不启动内核，不订阅普通日志，也不会把信号转发给内核。首次发现配置失败会返回错误。运行时连接断开会自动重试。
- 默认的 `run`、`pipe` 和根命令不启动采集器。同一观测点只运行一个采集器。客户端和路由器都观测同一次访问时，按 `Instance` 分开统计。

内核需要提供原生 `daemon.StartedService` 和连接追踪能力。以下配置使用本机 API，并开启 moonfruit 分支已有的近期连接保留功能。

```json
{
  "experimental": {
    "observability": {
      "enabled": true,
      "recent_connections": 4096,
      "recent_ttl": "5m"
    }
  },
  "services": [
    {
      "type": "api",
      "tag": "local-api",
      "listen": "127.0.0.1",
      "listen_port": 9999
    }
  ]
}
```

已有 API 服务时，只合并 [observability 配置](../deploy/sing-box/observability.json) 到现有的 `experimental`，保留其它设置。条数和时间同时限制历史记录，达到任一上限就可能淘汰。建议按峰值关闭速率乘以希望覆盖的断线时长估算条数，并留出内存余量。约每秒关闭 100 条时，4,096 条只能覆盖约 41 秒。关闭连接和活动连接一起出现在 gRPC 首帧中，编码后不能超过 32 MiB。无需启用 `expose_sensitive`，也无需配置第二个 API。没有此功能的版本可省略这一段，能否补回取决于内核实际保留的记录。默认历史可能在 GC 时被清除。

按实际环境设置 API 服务的 secret。远端使用 HTTPS 并校验证书。该 API 能读到敏感连接信息。建议仅监听回环地址，远程部署时限制可访问的客户端。

```bash
sing2seq run --collect -C config --instance macbook -u "$SEQ_URL" --status-interval 10s
sing2seq collect -D /etc/sing-box -c config.json --instance router -u "$SEQ_URL"
sing2seq collect --api-url https://router.example.org:9999 --instance router -u "$SEQ_URL"
```

| 参数 | 行为 |
| --- | --- |
| `-c`、`-C`、`-D` | 复用内核配置文件、目录及工作目录。按路径排序合并 .json，支持注释和 `-c stdin`。均未指定时使用 config.json |
| `--api-tag` | 多个 API 服务时按 tag 选择。本机的通配监听地址自动映射到回环地址 |
| `--api-url` | 显式地址跳过自动发现，密钥仅取自 `SING_BOX_API_SECRET`。自动发现时该变量可覆盖配置里的 secret |
| `-u`、`-k` | Seq URL 和写入密钥。采集模式下密钥也可通过 `SEQ_API_KEY` 设置。`--insecure` 只影响 Seq 的 TLS 校验 |
| `--instance` | 默认为主机名。多个内核应分别指定稳定名称。独立日志通道也需写入相同的 Instance |
| `--traffic-interval` | 默认 2s，最大 1m。控制原生增量采样周期，分钟分段始终按整分对齐 |
| `--status-interval` | 默认 0 不输出逐次状态。可设为 10s，额外记录内存、并发、速率与队列状态。内部心跳及对账始终开启 |
| `--traffic-details` | 允许在关闭事件中写入完整进程路径、用户等敏感信息。默认关闭。应用、目标、来源地址、包名和路由信息仍会写入 |
| `--traffic-db` | bbolt 状态及待发数据库。默认在系统用户配置目录的 sing2seq 子目录下按实例分文件，创建时权限 0600 |
| `--queue-bytes` | 默认 268435456，限制待发事件有效负载。元数据、页开销及可复用的空闲页均不计入，物理文件可超过此值 |
| `--max-active` | 默认和上限均为 32768。另有限制，单连接元数据 16 KiB，总计 64 MiB，按 protobuf 编码大小估算 |

SIGHUP 触发配置重读和重新订阅。`run` 同时转发给内核。重读失败时采集器沿用上次可用的地址。切换实例或 Seq 目的地请使用对应的数据库文件，避免把积压事件送往其他服务。数据库包含连接元数据和待发正文，请放在受限的持久化目录中。Docker 部署需挂载该目录。

## 在 Seq 使用

### 导入看板和 Signal

[看板模板](../deploy/seq) 包含两个看板、九个共享 Signal 和一条「流量归因」查询。以下命令在项目根目录执行，使用 seqcli 的默认连接。

导入前请确认目标服务器和 API Key 权限。建议使用具备 `Read`、`Write` 和 `Project` 权限的管理连接。四个受保护的 Signal 需要 `Project` 权限，即使不导入清理策略也需要此权限。

```bash
seqcli template import -i ./deploy/seq --state "$HOME/sing2seq-dashboard.state"
```

每台 Seq 服务器单独保管一个 state 文件。从 v1.4.0 升级时沿用原文件，seqcli 会按模板文件名更新已有对象。请先克隆要保留的自定义看板。

只导入此目录不会创建清理策略。如果已启用清理策略，更新 Signal 会改变关联策略的匹配范围。

| Signal（均以 sing-box · 开头） | 在 Events 和看板中的用途 |
| --- | --- |
| 时段流量 | 统计分钟增量与关闭尾段，供用量、出口与排名图使用 |
| 连接明细 | 查看已关闭连接。不完整连接图额外筛选 `Complete = false` |
| 原始日志 | 用 `ConnectionId` 与时间范围回查 sing-box 日志 |
| 采集诊断 | 查看 `Source = 'sing2seq'` 的启动、对账、缺口和其他诊断 |
| 流量对账、采集异常 | 分别查看对账窗口和缺口原因，供采集质量图使用 |
| 状态 | 查看启用 `--status-interval` 后的额外采样。采集质量看板的队列图合并状态与对账记录 |
| Macbook、Router | 分别筛选 `Instance = 'macbook'` 和 `Instance = 'router'`，对应 `--instance macbook` 和 `--instance router` |

### 选择单实例或多实例布局

默认模板按 `Instance` 分组，适合同时观察多台设备。只查看一台设备时，先完成上面的导入，再运行[看板更新脚本](../deploy/seq-dashboards.py)。

```bash
python3 deploy/seq-dashboards.py --instance macbook
```

单实例布局在两个看板顶部绑定对应的共享 Signal，图例和表格省去重复的实例名。即使以后有其他设备上报，统计仍只包含选中的实例。
脚本按 `Instance = 'macbook'` 这样的单条筛选条件查找共享 Signal。找不到或匹配多个时会停止更新。

脚本只更新已有的两个看板。默认使用 `$HOME/sing2seq-dashboard.state` 和 seqcli 默认连接，也可指定 `--state` 和 `--profile`。
切换到路由器时使用 `--instance router`。省略 `--instance` 可恢复多实例布局。重新导入整个模板目录也会恢复默认布局。

两个实例 Signal 属于独立的 `Instance` 分组，可与 `sing-box` 分组的事件类型组合。不要对整张看板套用「时段流量」，否则诊断和队列图会被过滤掉。

图表通过 `ref(...)` 引用对应的 Signal。Signal 默认启用索引，可在 **Data → Indexing** 查看。索引由 Seq 在后台建立，刚写入的数据也可以直接查询。模板不创建额外的字段索引。

- 「流量与路由」显示上下行和出口趋势，按应用、主域名、规则与出口、实际出口、客户端列出流量前 20 名。出口趋势隐藏固定图例，节点名称和总量可在「出口排名」查看。路由器上宜优先看客户端。
- 「流量采集质量」集中展示覆盖率、内核与采集量、未解释流量、补回量、不完整连接、采集与投递缺口、队列状态。队列图同时读取对账记录和可选状态采样。

看板先按字节汇总再换算单位，流量最多显示两位小数。较小的差额与队列大小使用 KiB。查询精确字节数可使用「流量归因」或下面的 SQL。

### 可选的数据清理

**导入[清理策略](../deploy/seq-retention)后，Seq 会在后台删除符合条件的过期事件，包括导入前已写入的历史数据。**

先在 **Data → Storage** 或通过 `seqcli retention list` 核对已有策略。更短的全局或重叠策略仍会提前删除事件。在 Events 中确认以下四个共享 Signal 的匹配范围。模板已将它们设为 Protected。

| 匹配的 Signal | 删除超过该期限的事件 | 范围 |
| --- | --- | --- |
| 状态 | 3 天 | `sing-box-status` 的 `traffic_status` |
| 原始日志 | 7 天 | 全部 `Source = 'sing-box'` 日志 |
| 时段流量 | 30 天 | `traffic_minute` 与 `connection_closed` 一起清理，保留相同的统计周期 |
| 采集诊断 | 90 天 | 全部 `Source = 'sing2seq'` 诊断，含对账、缺口和投递诊断 |

四条策略覆盖所有匹配的实例，仅作用于事件流 `stream`。没有全局删除规则。请先完成看板导入，再对**同一台服务器使用同一份 state 文件**导入清理模板。state 丢失时先核对已有对象，不要用新文件重复导入。

```bash
seqcli template import -i ./deploy/seq-retention --state "$HOME/sing2seq-dashboard.state"
seqcli retention list
```

更新期限时修改相应模板的 `RetentionTime` 并重复导入，例如 `30.00:00:00` 表示 30 天。停止清理需要在 Seq 中移除对应策略。仅停止导入不会禁用已创建的规则，也无法找回已删除的明细。看板直接查询原始事件，超过保留期的历史统计随之消失。

### 按发生时间统计用量

```sql
select sum(UploadDelta + DownloadDelta) / 1048576 as MiB
from stream
where @Timestamp >= Now() - 1h
  and Source = 'sing-box-traffic'
  and Instance = 'router'
  and EventID in ['traffic_minute', 'connection_closed']
group by Outbound, time(1m)
```

每个有流量且已结束的自然分钟，对仍在运行的连接写一条 `traffic_minute`。时间戳为该分钟起点，空闲分钟跳过。关闭时把未结算的尾段作为 `connection_closed` 的增量。短连接只产生关闭事件，尾段也可能为零。两类记录的 Delta 都以整数 bytes 存储，均需保留相同的统计周期。分钟分段按采集器时间结算，关闭事件使用 sing-box 的关闭时间。跨主机部署时请同步时钟，采样延迟和时钟偏差会影响分钟归属。当前分钟尚未结算。不要把 `Complete = true` 用于时段流量查询。

例如跨午夜的连接前两个分钟各消耗 30、50 MiB，关闭累计 90 MiB。尾段只补 10 MiB。加上同一分钟关闭的 5 MiB 短连接，三分钟的用量依次为 30、50、15 MiB，今天合计 65 MiB。

### 按关闭时间查连接

```sql
select count(distinct(TrackerId)) as Connections,
       sum(UploadBytes + DownloadBytes) / 1048576 as MiB
from stream
where Source = 'sing-box-traffic'
  and Instance = 'router'
  and EventID = 'connection_closed'
  and Complete = true
group by App
```

这里统计选定时段内关闭且连续观测的完整连接，可能包含更早的字节。示例中的两条连接均在今天结束，累计 95 MiB。单个完整连接上下行分别满足 `sum(Delta) = 关闭累计`。

### 追查一次访问

以 `Instance + ServiceStartedAt + TrackerId` 标识连接。路由入口为 `RouteOutbound`，最终节点为 `Outbound`。Rule 是内核的规则描述，默认路由标为 final，规则文本可能相同或截断。统计只覆盖进入 tracker 的流量，不能计量提前拒绝的连接、外层隧道开销或精确网卡用量。

fork 使用 optional sniffHost、logId、logCreatedAt，编号分别为 1000、1001、1002。旧版本缺少这些字段时仍可计量。用同实例下的数值型 `ConnectionId` 回查普通日志，限制时间在 `LogCreatedAt` 到 `ClosedAt` 附近。随机 uint32 可能重复，不能当作连接主键。日志使用相对时间时，带实例名的管道采用本机接收时间。

### 核对采集质量

内部每 5 秒或更快读取一次 `SubscribeStatus`。默认约每分钟在 Seq 写一条 `traffic_reconciliation`。首次有效样本建立基线，服务重启或累计值回退后重新建立。窗口以有效状态样本为边界，等待补偿或连接中断可使窗口变长。按服务启动时间和实例分别查看。

```sql
select sum(KernelBytes) as Kernel, sum(ObservedBytes) as Observed,
       sum(RecoveredConnections) as Recovered, sum(MissingBytes) as Missing,
       min(Coverage) as MinCoverage
from stream
where @Timestamp >= Now() - 1d
  and Source = 'sing2seq' and EventID = 'traffic_reconciliation'
group by Instance, ServiceStartedAt, time(5m)
```

| 字段 | 口径 |
| --- | --- |
| `KernelBytes` | 内核上下行累计数在该窗口的增量 |
| `ObservedBytes` | 采集器在该窗口确认的增量，包含活跃连接未结算的部分与补回的字节 |
| `RecoveredBytes`、`RecoveredConnections` | 补回的新增字节和补全的关闭记录数。不要再把补回量加到采集量 |
| `UnallocatedBytes` | 已知累计量但无法归属某分钟的字节，可能与补回量重叠 |
| `CarriedBytes`、`UnconfirmedBytes` | 上一窗口带入的有符号差值，以及仍待验证的正差值。状态流和连接流到达时间会不同 |
| `BaselineOverlapBytes` | 对账时估算的基线重叠字节数。只校正差值，不改变内核和连接的原始计数，不计入流量用量 |
| `MissingBytes` | 较早的内核读数在后续采样和快照检查后仍未对上的字节。已报告的差额不会每分钟累加 |
| `Coverage` | 估算字节覆盖率，按 100 × (1 − 已确认缺失量 / (内核增量 + 带入的正差值)) 计算。没有已确认缺失时为 100。结合待确认差额、窗口时长和缺口事件判断 |

建立基线时，首个内核读数可能已包含尚未到达的连接增量。如果上一次检查已观测到的字节到本次检查仍超出内核增量和带入差值之和，采集器将超出部分记为基线重叠。持续传输时，若整个窗口内每次检查都是连接流领先，结算时还会按最小领先量校正。只在窗口末尾领先一次的字节仍带入下一窗口核对。

覆盖率描述客户端收到的字节。它无法证明所有短连接都被观测，也不保证 Seq 已收到所有明细。持续大流量可能暂时掩盖小额差值。按发生时间查询仍使用两类 Delta，不把对账事件当作新增用量。

## 数据缺口和投递

- 首次接管活动连接时排除已有累计量，跳过未知历史。重连后核对启动时间、持久化记录和快照。仅在同一服务、可去重的范围内补回缺失连接，标记 `Recovered = true`。只有关闭快照的连接仍标记 `Complete = false`。能定位到同一分钟的字节进入 Delta，未知时段的字节保留在累计值和 Unallocated 中，冷启动前的流量保留在 Baseline 中。无法恢复已被内核淘汰的明细。
- 冷启动以首帧中最新的连接创建或关闭时间作为补录边界，空快照使用内核服务启动时间。淘汰已结算 ID 时按其连接创建时间推进边界。时间均取自 sing-box，未知连接须在边界之后创建才允许补录。时间戳精度为毫秒，恰好与边界同毫秒的未知连接会保守跳过。首帧为空时，若未见新建事件且关闭时间早于本次订阅请求，需由近期快照确认。
- 内核累计值连续领先，或关闭记录缺少累计数时，采集器临时打开第二条 gRPC 连接订阅，只读取一次快照，检查服务启动时间后只处理已关闭记录。两次请求至少间隔 15 秒，单次请求超时 8 秒。主订阅保持运行。缺少总数的关闭事件最多等 25 秒，留出调度时间，超时按 `missing_total` 标记。状态流独立重试，心跳超时或出错会探测服务，探测失败或服务重启时重新连接主订阅。
- 连接和流的 gRPC 窗口均为 4 MiB。TCP 接收缓冲请求 2 MiB，系统可能限制大小，设置失败后继续使用默认值。接收端按 64 KiB 分块估算缓存，最多 128 帧、8 MiB 预算，单个大帧可独占预算。另有当前正在接收或处理的帧、快照、解码及队列开销。这些限制不代表进程内存上限。
- 每次事务同时保存待发分段及计量状态。正常运行约每 250 ms 刷新，达到批量阈值会提前刷新。进程异常结束时，尚未进入事务的事件可能丢失。同时持久化最多 16,384 个近期结算 ID，最长一小时。淘汰时收窄允许补录的时间范围，防止旧历史被重复计入。单次快照优先补录最近 16,384 条关闭记录，已跟踪连接仍会结算。超出预算的候选会报告 `history_capacity`。
- 每批最多 200 条、1 MiB。HTTP 临时失败后退避重试。成功后删除本地记录。若响应丢失可能出现重复投递，用 EventKey 查重。对账或计费场景需单独去重。
- 队列超限时保留旧事件，丢弃无法入队的新记录，记录缺口计数。非法批次拆分后隔离丢弃无法投递的单条事件，记录 `seq_rejected`。若分钟记录被拒收，待投递的对应关闭事件也会设为 `Complete = false` 并标记 `DeliveryLoss = true`。macOS 和 Linux 上剩余磁盘不足 32 MiB 会暂停写入并重试。文件不自动缩小，需按磁盘情况安排停机维护。
- `collector_gap` 的 `traffic_counters_unavailable` 表示内核未提供有效的流量累计值。`unaccounted_bytes` 表示采集侧差额，具体字节见 `MissingBytes`。`queue_loss` 是本地队列丢弃，`seq_rejected` 是 Seq 拒收。后两种待队列排空后汇总上报。
- 对比 `collector_gap`、`collector_started`、`connection_closed` 的 IncompleteReason 和队列状态识别缺口。状态速率按相邻有效采样的实际时间差计算，不能累加累计值。

## 开发验证

```bash
go test -race ./...
go vet ./...
SING_BOX_SRC=/path/to/sing-box go test -count=1 ./internal/boxapi
go build -o /tmp/sing2seq ./cmd/sing2seq
SING2SEQ_TEST_BOX=/path/to/sing-box-binary SING2SEQ_TEST_BINARY=/tmp/sing2seq \
  go test -count=1 ./cmd/sing2seq -run TestNativeCollection
go test ./internal/traffic -bench BenchmarkShortConnections -benchtime=1000000x
```

协议一致性检查需要 protoc。更新内部协议子集后，在项目根目录使用匹配的 protoc-gen-go 和 protoc-gen-go-grpc 重新生成客户端。

```bash
protoc -I . --go_out=paths=source_relative:. \
  --go-grpc_out=paths=source_relative:. internal/boxapi/traffic.proto
```
