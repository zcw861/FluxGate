# FluxGate

FluxGate 是一个基于 C++11、Linux epoll 和 CMake 的四层 TCP 负载均衡网关，使用 Acceptor 分批轮转接入和多 Worker Reactor 双向转发，支持 TCP 半关闭和限时停机排空。

内置全局连接预算、独立的待接入队列和本机资源退避，可通过回环管理端口获取 Prometheus 指标及存活、就绪状态。

独立的健康检查线程在有限并发与固定周期内探测后端，按连续失败和成功阈值摘除并恢复节点。

[项目说明](项目说明.md) · [架构设计](docs/架构设计.md) · [构建与验证](docs/构建与验证.md) · [性能压测](docs/性能压测.md)
