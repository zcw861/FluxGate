# 构建与验证记录

验证日期：2026-07-02

## 环境

- Manjaro Linux，Linux 6.18.32-1-MANJARO x86_64
- AMD Ryzen 5 5600H，12 个逻辑处理器
- CMake 3.16+
- GCC/Clang C++11 模式
- 两个本地 Nginx 测试后端

## 已验证项目

1. Release 模式 CMake 配置与编译：通过。
2. CTest 单元测试：通过。
3. `--check` 配置解析和后端地址解析：通过。
4. 双后端 HTTP 双向转发：通过。
5. 主动终止后端后的健康摘除和剩余节点接管：通过。
6. AddressSanitizer：通过，未发现已知内存错误。
7. UndefinedBehaviorSanitizer：通过，未发现已知未定义行为。
8. CMake `install`：可安装可执行文件和默认配置。
9. ApacheBench 200 并发、80,000 次 keep-alive：0 失败，62,736.24 req/s，P99 6 ms。
10. ApacheBench 100 并发、5,000 次短连接：0 失败，13,181.73 req/s，P99 9 ms。
11. 节点摘除后 ApacheBench 20,000 次请求：0 失败，62,694.94 req/s，P99 3 ms。
12. wrk 200 并发、60 秒：7,037,381 次请求，117,285.96 req/s，平均 1.69 ms，P99 3.13 ms。
13. wrk 500 并发、300 秒：33,789,395 次请求，112,599.55 req/s，平均 4.41 ms，P99 6.50 ms。

wrk 两轮均未输出 `Socket errors` 统计。测试结束时出现的少量 `Connection reset by peer` 集中在客户端主动终止 keep-alive 连接的收尾阶段。

## 基础复现命令

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/fluxgate -c config/fluxgate.conf --check
bash tools/smoke_test.sh ./build/fluxgate
ulimit -n 65535
BACKEND_MODE=nginx bash tools/stress_test.sh ./build/fluxgate
```

## 持续压测命令

```bash
wrk -t4 -c200 -d60s --latency http://127.0.0.1:18080/benchmark
wrk -t6 -c500 -d300s --latency http://127.0.0.1:18080/benchmark
```

## Sanitizer

```bash
cmake -S . -B build-asan \
  -DCMAKE_BUILD_TYPE=Debug \
  -DFLUXGATE_ENABLE_SANITIZERS=ON
cmake --build build-asan -j
ctest --test-dir build-asan --output-on-failure
ASAN_OPTIONS=detect_leaks=1 bash tools/smoke_test.sh ./build-asan/fluxgate
```

## 结果边界

- ab 结果是短时微基准，主要用于功能和分档比较。
- wrk 结果更适合描述持续 keep-alive 吞吐能力。
- 回环网络结果不能直接等同于跨主机生产性能。
- “摘除后 0 失败”不表示后端宕机瞬间完全无损。

## 阶段 0 的基线复现

以上为历史记录。在 Ubuntu 24.04 上复现阶段 0，先安装构建、验证和压测工具。WSL 2 中可在 Linux 文件系统内检出和构建，以复现本次运行条件。

```bash
sudo apt-get update
sudo apt-get install -y --no-install-recommends build-essential clang libclang-rt-dev cmake git python3 curl nginx apache2-utils
```

```bash
CXX=g++ cmake -S . -B build-baseline -DCMAKE_BUILD_TYPE=Release
cmake --build build-baseline --parallel 2
ctest --test-dir build-baseline --output-on-failure
./build-baseline/fluxgate -c config/fluxgate.conf --check
bash tools/smoke_test.sh ./build-baseline/fluxgate
BASELINE_ONLY=1 BACKEND_MODE=nginx bash tools/stress_test.sh ./build-baseline/fluxgate
```

基准脚本自动启动独立网关和两个 Nginx 后端，每个场景的 ApacheBench 并发数为 32。默认连续运行三轮，每轮依次执行 100,000 次 keep-alive 请求、带 256 条额外空闲连接的 100,000 次 keep-alive 请求，以及 5,000 次短连接请求。固定端口发生冲突时可以设置 `LISTEN_PORT`、`BACKEND1_PORT` 和 `BACKEND2_PORT`。

对照 Worker 数量时可用 `STRESS_WORKERS=4`、`STRESS_WORKERS=8` 或 `STRESS_WORKERS=auto`。需要延长每轮时，可显式设置 `BASELINE_REQUESTS` 和 `SHORT_REQUESTS`。

- `baseline/manifest.json` 记录构建提交、实际二进制 SHA-256、机器、CPU 亲和性和进程限制。若使用其他提交的二进制，运行时用 `BASELINE_COMMIT` 标明它的构建提交。
- `baseline/fluxgate.conf`、两份 `nginx-*.conf`、版本文件和网关日志记录拓扑与执行环境。每个场景保留 ApacheBench 原始输出和包含 P99、CPU 时间、RSS、fd 样本的 JSON。
- `baseline/summary.json` 汇总三轮的中位数、最小值和最大值，并保存失败、非 2xx 和长连接复用计数。CPU、RSS 和 fd 指标来自网关进程，RSS 和 fd 峰值以采样时刻为准。

GitHub Actions 的 **Linux validation** 工作流包含 GCC、Clang、ASan/UBSan 和 TCP 冒烟验证。手动运行时可选择收集三轮基准结果，原始数据、CMake 缓存和实际编译命令会打包为 `fluxgate-linux-baseline`。工作流固定了使用 Node.js 24 的官方 Actions 提交。 [Linux CI 配置](../.github/workflows/linux.yml) · [GitHub Actions 运行时更新](https://github.blog/changelog/2026-09-23-node-20-is-no-longer-available-in-github-actions/)

## 阶段 0 本机实测

2026-12-05，在 Ryzen 5 9600X、12 个逻辑 CPU 的 Ubuntu 24.04.5 / WSL 2 环境中，从提交 `63e4d8fafbe028416939a7e8ff42c0f94e3260c0` 构建。GCC 13.3 和 Clang 18.1 的 Release 构建及 Clang ASan/UBSan Debug 构建均通过 CTest、配置校验和冒烟测试。GitHub Actions 的远端运行记录待首次推送触发。

| 场景 | 三轮吞吐中位数（req/s） | 三轮 P99 中位数（ms） | 每轮网关 CPU 时间中位数（s） |
| --- | ---: | ---: | ---: |
| Keep-alive | 82,945.29 | 1 | 2.80 |
| Keep-alive + 256 条空闲连接 | 84,516.21 | 1 | 2.86 |
| 短连接 | 11,650.56 | 3 | 0.79 |

九次测试完成 615,000 个正式请求，ApacheBench 记录的失败请求和非 2xx 响应均为 0。混合负载三轮吞吐从 43,260.27 到 86,577.76 req/s，P99 为 1–2 ms。这些短时回环数据用于同机回归对照。

本机完整报告和原始产物保存在 `benchmark-results/stage0-wsl-20261205-212515-63e4d8f/`，包括九份 ApacheBench 输出、资源样本、配置、构建日志和测试脚本快照。该目录沿用本地压测产物的 Git 忽略规则。
