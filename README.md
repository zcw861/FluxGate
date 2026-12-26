# FluxGate

FluxGate 是一个用 C++11 和 Linux epoll 实现的四层 TCP 负载均衡网关。它按加权最少连接算法为新连接选择健康后端，支持非阻塞双向转发、TCP 半关闭、慢端背压和后端在线排空。

[快速开始](#快速开始) · [源码导航](#源码导航) · [本机演示](#在本机观察一次转发) · [连接处理与运维](#连接处理与运维) · [短连接性能](#短连接性能)

## 快速开始

在 Linux 或 WSL 2 的仓库根目录运行以下命令。需要 **CMake 4.4 或更高版本** 和支持 C++11 的编译器，完整测试还需要 Bash、Python 3 和 curl。先在构建终端运行 `cmake --version`。版本较低时可按[构建环境](docs/构建与验证.md#当前构建环境)单独安装 CMake 4.4.2。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
./build/fluxgate -c config/fluxgate.conf --check
bash tools/smoke_test.sh ./build/fluxgate
```

`--check` 校验配置并解析地址，随后退出。要验证实际转发，可运行上面的冒烟脚本。它会启动两个临时 HTTP 后端和网关，停止其中一个后端，再验证另一个仍能响应。成功时输出 `smoke test passed`。

## 源码导航

从[进程入口](src/app/main.cpp)开始，按一条连接的处理顺序阅读以下模块。每个目录包含头文件、实现和对应的 `CMakeLists.txt`。

| 要查看的功能 | 源码目录 |
|---|---|
| 读取配置、建立监听 | [config](src/config/) · [net](src/net/) |
| 客户端接入、来源限制与派发 | [admission](src/admission/) |
| 工作线程接管连接、处理事件 | [worker](src/worker/) |
| 选择后端、健康检查 | [backend](src/backend/) |
| 双向转发、会话池与缓冲区 | [session](src/session/) |
| 指标统计、管理接口 | [metrics](src/metrics/) · [management](src/management/) |
| 日志、告警与文件描述符管理 | [base](src/base/) |

例如，修改转发逻辑后可以用 `cmake --build build --target fluxgate_session` 单独编译会话模块。运行前再构建 `fluxgate` 生成包含本次修改的程序。[按模块构建与测试](docs/构建与验证.md#按模块构建与测试)

## 在本机观察一次转发

[默认配置](config/fluxgate.conf)监听 `0.0.0.0:8080`，管理端口和延迟采样均关闭。下面的演示生成独立配置，将业务监听限制在本机，并开启管理端口和全量采样。请先确认端口 8080、9001、9002 和 9090 空闲。

在第一个 Bash 终端启动两个[演示后端](tools/demo_upstream.py)和网关。演示结束时按 `Ctrl+C` 停止网关，子 Shell 退出时会清理两个后端。

```bash
(
  set -e
  sed -e 's/^listen_host = .*/listen_host = 127.0.0.1/' \
      -e 's/^management_port = .*/management_port = 9090/' \
      -e 's/^latency_sample_interval = .*/latency_sample_interval = 1/' \
      config/fluxgate.conf > build/demo.conf

  python3 tools/demo_upstream.py --name app-1 --port 9001 &
  app1=$!
  python3 tools/demo_upstream.py --name app-2 --port 9002 &
  app2=$!
  trap 'kill "$app1" "$app2" 2>/dev/null || true' EXIT
  ./build/fluxgate -c build/demo.conf
)
```

在第二个终端检查网关状态。等 `/readyz` 返回 `ready` 后请求 `/demo`，响应中的 `backend` 字段会标明处理请求的节点。

```bash
curl -fsS http://127.0.0.1:9090/livez
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS --write-out '\n' http://127.0.0.1:8080/demo
curl -fsS http://127.0.0.1:9090/metrics | grep '^fluxgate_first_response_seconds_count '
```

最后一条命令显示已采样且成功向客户端写回数据的连接数。每条连接只在首次写回时计一次，首个业务响应后可看到计数增加。

管理端口固定监听 `127.0.0.1`。`/livez` 检查进程存活。`/readyz` 仅在网关处于服务状态、有剩余连接额度、未进入资源退避且有可接入的 Worker 和健康后端时返回 HTTP 200。排空期间，存活检查仍可返回 200，就绪检查返回 503。

## 连接处理与运维

- **接入与转发**　默认4个Worker分别监听同一业务端口，各自用epoll接管连接并完成转发。单监听模式由主线程通过有界SPSC队列按批派发并合并eventfd唤醒。两种模式都支持慢端背压。
- **容量保护**　默认全进程共用4096条连接额度，覆盖已接入、排队、建连和转发。单监听模式下每个Worker的派发队列默认最多1024条。启动时按预算和进程软限制预扩容文件描述符表，失败时按需扩容。
- **后端选路**　按活动连接数与权重的比值选取可用节点，同分时轮转。排除排空节点后，候选达到192个时分两段扫描，减少重复读取。见[选路对照与适用范围](docs/性能优化详录.md#加权选路的扫描成本)。
- **故障恢复**　后台线程执行有界并发[健康检查](docs/架构设计.md#7-主动健康检查)。默认使用TCP探测，可为后端设置 `health_http_path` 改用HTTP。将 `passive_failure_threshold` 设为正值可启用被动摘除。开启 `connect_retry = 1` 后，上游建连失败可在首次建连的总时限内切换一次。已开始转发的会话不会重放。见[持续流量下的故障演练](docs/性能优化详录.md#持续流量下的故障演练)。
- **路由更新**　`SIGHUP` 只重载后端配置，包括节点列表、权重和 `draining`。同时更改 `[server]` 或 `[health_check]` 会导致整次重载被拒绝。`SIGUSR1` 恢复上一份内存路由，磁盘配置保持原样。已有会话继续使用原后端。
- **停机排空**　收到 `SIGTERM` 或 `SIGINT` 后停止接入，默认最多等待 5 秒排空已有会话和已入队的连接。
- **延迟观测**　`latency_sample_interval` 设为 `0` 关闭采样，`1` 全量采样，`64` 表示每 64 次随机抽取一次。调整采样间隔或管理端口后需重启。启用后可从 `/metrics` 查看派发等待、首次选路、上游建连、首次写回、各 Worker 的循环耗时和队列深度。[指标定义与 PromQL 示例](docs/性能优化详录.md#prometheus导出与读取)

## 选择监听方式

在 `[server]` 配置 `reuse_port`，修改后重启生效。用 `./build/fluxgate --check -c config/fluxgate.conf` 查看实际Worker数量和最终选择的0或1。

| 配置 | 接入方式 |
|---|---|
| `auto` 或省略 | 实际Worker数为4且 `dispatch_wait_us` 和 `queue_timeout_ms` 都为0时使用多监听，其余情况使用单监听。 |
| `0` | 强制单监听，适合需要派发队列或固定轮转的部署，也可用于回退。 |
| `1` | 强制多监听。若设置了非零派发等待或排队超时，启动校验失败。 |

多监听让每个Worker通过SO_REUSEPORT接收自己的连接，主线程继续处理信号、发布和回滚。内核分配可能不均，`pending_per_worker` 不控制内核积压。每个监听使用独立的 `backlog`，各Worker共享同一进程的接入和资源上限。管理端口始终独立。详见[性能对照与取舍](docs/性能优化详录.md#多监听端到端验收)。

## 突发接入与调度

以下调度对照适用于单监听模式。两个调度参数都在 `[server]` 中配置，默认关闭，修改后需重启。优先保障短连接吞吐时建议保留默认值。这里的存量回显指已建立连接发出探测数据后，等待同一份数据原样返回。若突发期间往返变慢，可先单独试用 `adaptive_batch = 1`。本机双 Worker 回环对照中，单开这一项让突发时的存量回显 P99 从 1.95ms 降到 1.57ms，256 并发冷启动吞吐同时下降 6.72%。两项指标来自不同负载，部署前请按实际流量复测。

| 参数 | 默认值 | 启用后的行为 |
| --- | ---: | --- |
| `dispatch_wait_us` | 0 | 在新批次开始时检查排队等待。达到设定的微秒数，且相邻队列更短、未超阈值时优先改投。只改变派发顺序，`queue_timeout_ms` 仍独立决定是否丢弃超时连接。 |
| `adaptive_batch` | 0 | Worker 先处理就绪 I/O，默认每轮最多接管 16 条。设为 1 后按事件数与队列积压调整到 8 至 32 条，受 `max_events` 约束。 |

多监听模式先处理存量I/O，再尝试接入新连接。打开 `adaptive_batch` 后，繁忙时每轮从16次缩到8次。没有用户态派发积压，队列深度、队列等待样本和用满批次后队列仍非空的次数均为0。此时可用各Worker的接管计数核对分配偏斜。

开启 `latency_sample_interval` 后可从 `/metrics` 核对各 Worker 的接管数量、批次用满后仍有积压的次数、eventfd 读取次数和合并通知数。调度计数按实际事件累计。[调度指标说明](docs/性能优化详录.md#按worker核对接管与唤醒) · [突发流量与存量回显实测](docs/性能优化详录.md#突发调度实测)

## 接入与过载保护

[默认配置](config/fluxgate.conf)关闭新增限额，重复告警默认按 Worker 和故障类型汇总。以下参数均在 `[server]` 中设置，更改后需重启。

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `admission_rate`、`admission_burst` | 0、0 | 全局每秒新连接数与突发容量。速率为 0 时关闭，启用后突发量为 0 表示取每秒速率。 |
| `source_rate`、`source_burst` | 0、0 | 每个直连 IP 的速率与突发容量，规则同全局。 |
| `source_max_connections` | 0 | 每个直连 IP 在排队、建连和转发中的连接总数上限。 |
| `source_table_capacity`、`source_idle_seconds` | 4096、60 | 来源表的条目数上限和空闲回收时间。启用来源限制后，表满时拒绝无法登记的新来源。 |
| `max_connecting` | 0 | 所有 Worker 共享的上游在途建连上限。健康探测单独计数。 |
| `queue_timeout_ms` | 0 | Worker 接管时检查排队时长，达到上限则在选路前关闭连接。 |
| `admission_observe_only` | 0 | 设为 1 时仅记录新增策略的超限，原有全局连接额度、队列容量和资源退避仍生效。 |
| `warning_interval_ms` | 1000 | 无可用后端和建连失败的重复告警汇总间隔，设为 0 逐条输出。 |

**建议先观察再执行。** 先设定目标限额并打开 `admission_observe_only = 1`，开启本机管理端口后从 `/metrics` 查看 `fluxgate_admission_observed_total`。同一连接可以命中多项规则。确认共享出口的影响后，将观察开关改回 0 并重启。实际拒绝按原因计入 `fluxgate_connections_rejected_total`，每条连接只计一次。

来源取 TCP 对端地址。NAT 或前置代理可能使多个用户共用一个额度。限额检查在 `accept4` 成功后执行，无法限制内核握手流量。[各项规则与回退步骤](docs/性能优化详录.md#接入与过载保护) · [过载恢复与开销实测](docs/性能优化详录.md#过载与恢复实测)

## 会话复用与缓冲内存

以下三项都在 `[server]` 中设置，默认值均为 0，更改后重启生效。可以逐项启用，通过本机 `/metrics` 观察效果。

| 参数 | 启用后的行为 | 主要指标 |
| --- | --- | --- |
| `session_cache_per_worker` | 每个 Worker 最多保留指定数量的空闲会话存储。回收前先释放连接、后端租约和缓冲区。 | `fluxgate_session_allocations_total`、`fluxgate_session_reuses_total` |
| `buffer_initial_size` | 每方向从指定字节数开始，按需增长到 `buffer_size`。例如设为 4096，单条会话的双向初始容量为 8 KiB。设为 0 时维持固定容量。 | `fluxgate_buffer_bytes`、`fluxgate_buffer_allocations_total` |
| `buffer_budget_bytes` | 所有 Worker 共用的转发缓冲字节上限。换档时新旧块都计入预算，观察模式下也执行。 | `fluxgate_buffer_resize_denied_total`、`fluxgate_connections_rejected_total{reason="buffer_budget"}` |

预算不足时，新连接在发起上游建连前关闭，已有会话保留当前缓冲区继续转发。计算容量时，除双向初始缓冲外还需为大响应换档预留空间。进程 RSS 还受实际触及的内存页、分配器和其他对象影响。[设计与测试](docs/性能优化详录.md#会话与缓冲区管理) · [分组性能对照](docs/性能优化详录.md#会话与缓冲性能对照)

## 短连接性能

### 当前版本的多核复测

2026-12-26，Ryzen 5 9600X、WSL2 Ubuntu24.04、GCC13.3 Release，4个工作线程共享8个逻辑CPU，使用默认多监听，关闭延迟采样。每轮单独创建回环网络，两路ApacheBench合计256并发、12,000次短连接，不预热。两版按相反的起跑顺序各测两批，共各20轮。P99是按耗时排序后覆盖99%请求的时间。

| 网关版本 | 成功吞吐中位数（请求/秒） | P99中位数 | 最差轮P99 | 失败请求 |
|---|---:|---:|---:|---:|
| `45b246a` | 28,312 | 14毫秒 | 26毫秒 | 0 |
| `6a85ea0` | 28,718 | 14.5毫秒 | 24毫秒 | 0 |

本次网关只在启动时给工作线程命名，方便分别统计CPU耗时、等待及迁移。逐对计算的吞吐变化中位数为+0.34%，没有验证出稳定提速。独立回环正式对照两版均达到256并发每轮30毫秒目标。此前共用网络时当前版24轮中有2轮超过30毫秒，独立回环试跑也有一轮达到60毫秒。不同条件的结果分开保留。

选线程数时先固定网关和后端的CPU范围，再检查发压端是否还有余量。自动监听模式下，两路发压时4线程吞吐最高，四路发压、网关使用6个逻辑CPU时8线程最高。保留默认4线程、系统调度和优先处理已有连接的读写。[完整结果与限制](docs/性能压测.md#327-逐轮独立回环的新旧版本复测) · [多核复测命令](docs/部署与运维.md#对照工作线程与cpu布局)

### 历史优化对照

在WSL2回环、相同8个逻辑CPU范围、4个Worker和256并发下，关闭延迟采样，每组9轮。新版单监听与默认多监听的成功吞吐中位数分别为22171和37500次/秒，P99中位数分别为14和10ms。2和8个Worker强制多监听的吞吐均低于同版单监听。另用4个逻辑CPU测试偏载突发，已有连接发送探测字节到收到原样回复的往返P99从0.641降到0.302ms，新连接完成P99从4.429升到5.742ms。[完整测试条件与限制](docs/性能优化详录.md#多监听端到端验收)

启动时预扩容文件描述符表的收益集中在**冷启动突发接入**。下表对比 `0cd35db` 和 `471501a`。测试在 Ryzen 5 9600X、WSL 2、Ubuntu 24.04、GCC 13.3 Release 下进行，两个本机 NGINX 进程作为后端，各返回 39 字节正文。每轮 256 并发、12,000 次 HTTP 短连接请求，预热组先在同一进程完成等量请求。

| 场景 | 每版轮数 | 客户端 P99 中位数 | 成功吞吐中位数（请求/秒） | 吞吐变化 |
| --- | ---: | ---: | ---: | ---: |
| 冷启动，2 个 Worker | 7 | 59 → 19 ms | 21,495 → 23,576 | +9.7% |
| 冷启动，4 个 Worker | 5 | 59 → 12 ms | 25,572 → 29,925 | +17.0% |
| 预热后，2 个 Worker | 5 | 20 → 20 ms | 23,952 → 24,374 | +1.8% |

在后续版本 `4ced71a` 的双 Worker 全量采样对照中，256 并发冷启动时，从派发到首次写回平均约 10.368 ms，其中等待 Worker 接管约 8.475 ms。两项均为五轮均值的中位数。首次写回包含排队等待，各阶段的 P99 不能相加。

回环结果仅供同环境对照。32、128、256 并发短连接的本机验收要求每轮 P99 ≤ 80 ms、失败率 ≤ 0.1%。[验收条件与复现方式](docs/性能压测.md#25-当前短连接验收口径) · [采样开销与复测结果](docs/性能优化详录.md#采样对照方法)

## 延伸阅读

[项目说明](项目说明.md) · [架构设计](docs/架构设计.md) · [构建与验证](docs/构建与验证.md) · [性能压测](docs/性能压测.md) · [性能优化详录](docs/性能优化详录.md) · [部署与运维](docs/部署与运维.md)
