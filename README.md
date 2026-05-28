# KVServer

基于 Raft 共识算法的分布式键值存储服务，使用 gRPC 进行节点间通信和客户端访问。

## 特性

- **Raft 共识**：支持 Leader 选举、日志复制、快照与日志压缩
- **gRPC 接口**：提供 Get / Set / Delete 及快照安装接口
- **本地快照**：日志长度超过阈值时自动触发本地快照，重启后自动恢复
- **InstallSnapshot**：落后节点可通过 Leader 推送快照快速追平数据
- **持久化**：WAL 日志与定期快照持久化到本地磁盘

## 快速开始

### 1. 启动三节点集群

```bash
./start.sh
```

该脚本会编译 `cmd/server` 并在后台启动 3 个节点，日志输出到 `logs/` 目录。

### 2. 停止集群

```bash
./stop.sh
```

### 3. 运行集成测试

```bash
go test -v ./test/...
```

测试涵盖：
- 本地快照触发与恢复
- 落后节点通过 InstallSnapshot 同步
- 节点重启后的数据恢复
- 多节点数据一致性

## 项目结构

```
.
├── api/                # Protocol Buffers 定义与生成代码
│   ├── kv/             # KV 服务 gRPC 接口
│   └── raft/           # Raft 节点间通信接口
├── cmd/server/         # 服务端入口
├── configs/            # 三节点示例配置
├── internal/
│   ├── config/         # YAML 配置解析
│   ├── node/           # 节点生命周期管理（Raft + Storage + gRPC）
│   ├── protocol/       # 命令协议与 ApplyMsg 定义
│   ├── raft/           # Raft 核心实现（选举、日志、快照、传输）
│   ├── server/         # gRPC KV 服务实现
│   └── storage/        # 内存状态机、持久化、WAL
├── test/               # 集成测试
├── start.sh            # 一键启动集群
└── stop.sh             # 一键停止集群
```

## 配置示例

见 `configs/config1.yaml`：

```yaml
server:
  grpc_addr: ":50051"
  raft_addr: ":7001"
  node_id: 1

peers:
  2:
    raft_addr: "localhost:7002"
    kv_addr: "localhost:50052"
  3:
    raft_addr: "localhost:7003"
    kv_addr: "localhost:50053"
```

## 注意事项

- `data/`、`logs/`、`bin/` 为运行时目录，已加入 `.gitignore`，请勿提交到版本控制。
- 当前为单 Raft 集群实现，未启用分片（shard）或多集群管理（meta）。
