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
├── api/                     # Protocol Buffers 定义与生成代码
│   ├── kv.proto             # KV 服务接口定义（Get / Set / Delete / InstallSnapshot）
│   ├── kv/                  # KV 服务生成的 gRPC Go 代码
│   │   ├── kv.pb.go         # Protobuf 消息结构
│   │   └── kv_grpc.pb.go    # gRPC 客户端/服务端接口
│   ├── raft.proto           # Raft 节点间通信接口定义
│   ├── raft/                # Raft 通信生成的 gRPC Go 代码
│   │   ├── raft.pb.go
│   │   └── raft_grpc.pb.go
│   └── meta.proto           # 元数据接口定义（预留）
│
├── cmd/
│   └── server/
│       └── main.go          # 服务端入口：解析配置、创建 Node、启动服务
│
├── configs/                 # 三节点示例配置
│   ├── config1.yaml         # 节点 1 配置（gRPC :50051, Raft :7001）
│   ├── config2.yaml         # 节点 2 配置（gRPC :50052, Raft :7002）
│   └── config3.yaml         # 节点 3 配置（gRPC :50053, Raft :7003）
│
├── examples/
│   └── client/
│       └── main.go          # Go 客户端示例：自动发现 Leader，演示读写删
│
├── internal/
│   ├── config/
│   │   └── config.go        # YAML 配置解析（Server / Peers 结构）
│   │
│   ├── errors/
│   │   └── errors.go        # 全局错误定义
│   │
│   ├── node/
│   │   └── node.go          # 节点生命周期管理：组合 Raft + Storage + gRPC
│   │                        #   - NewNode：初始化所有子组件
│   │                        #   - Start：恢复快照 → 启动 Raft → applyLoop → KV gRPC
│   │                        #   - applyLoop：从 applyCh 接收提交，分发命令或触发快照
│   │                        #   - sendSnapshot：Leader 向落后节点推送快照
│   │
│   ├── protocol/
│   │   └── protocol.go      # 命令协议与 ApplyMsg 定义
│   │                        #   - Command：GET / SET / DEL
│   │                        #   - ApplyMsg：普通日志或快照通知
│   │                        #   - ParseCommand / FormatResponse：文本协议解析
│   │
│   ├── raft/                # Raft 核心实现
│   │   ├── raft.go          # 状态机主逻辑
│   │   │                    #   - 三种状态：Follower / Candidate / Leader
│   │   │                    #   - run()：状态轮询（选举超时检测）
│   │   │                    #   - applyLoop()：日志提交到 applyCh，超阈值触发快照
│   │   │                    #   - heartBeat()：Leader 定期发送心跳
│   │   │                    #   - Propose()：Leader 接收客户端写请求并复制日志
│   │   │                    #   - CallVoteRequst() / CallHeartBeat()：发起选举/心跳
│   │   │                    #   - advanceCommitIndex()：多数派匹配后推进 commitIndex
│   │   │                    #   - persist()：原子保存 term / voteFor / log
│   │   ├── grpc_raft.go     # Raft gRPC 服务实现
│   │   │                    #   - RequestVote：处理投票请求（term 比较、日志新旧检查）
│   │   │                    #   - AppendEntries：处理日志追加/心跳（PrevLog 匹配、冲突回退）
│   │   │                    #   - InstallSnapshot：接收 Leader 推送的快照
│   │   │                    #   - StartGRPC / StopGRPC：Raft 内部 gRPC 生命周期
│   │   ├── transport.go     # 节点间网络传输层
│   │   │                    #   - PeerConn：维护到各节点的 gRPC 连接
│   │   │                    #   - SendHeartBeat：发送空心跳或带日志的 AppendEntries
│   │   │                    #   - ReplicateLog：Leader 主动复制日志到 Follower
│   │   │                    #   - SendVoteRequest：并行发送 RequestVote
│   │   │                    #   - replicateToPeer：单节点日志复制与快照触发逻辑
│   │   │                    #   - SetSnapshotHandler：注册快照推送回调
│   │   └── snapshot.go      # 快照管理
│   │                        #   - Snapshot()：截断日志并保存快照数据
│   │                        #   - SnapshotDone()：Leader 确认快照发送完成
│   │                        #   - InstallDone()：Follower 安装快照后更新索引
│   │                        #   - TrimLog() / trimLogLocked()：按索引截断日志
│   │                        #   - ResetSnapshotting() / ResetSnapshotPending()：重置标志
│   │
│   ├── server/              # gRPC KV 服务实现
│   │   ├── grpc_server.go   # gRPC KV 服务端
│   │   │                    #   - KVGRPCServer：实现 Get / Set / Delete / InstallSnapshot
│   │   │                    #   - Set/Delete：构造 Command → JSON → Raft.Propose
│   │   │                    #   - Get：直接读 MemoryStorage（无需共识）
│   │   │                    #   - InstallSnapshot：加载快照到状态机，通知 Raft
│   │   │                    #   - SendSnapshot：Leader 主动向节点推送快照
│   │   │                    #   - RunGPRCServer：启动 gRPC 服务并注册反射
│   │   └── handler.go       # 本地命令分发器（文本协议/TCP 备用）
│   │                        #   - Dispatch：按 CmdGet / CmdSet / CmdDel 操作 MemoryStorage
│   │
│   └── storage/             # 存储层
│       ├── engine.go        # 存储引擎接口占位
│       ├── memory.go        # 内存状态机
│       │                    #   - 线程安全的 map[string]string
│       │                    #   - Serialize / LoadFromSnapshot：gob 序列化用于快照
│       ├── persistent.go    # 持久化组件
│       │                    #   - Persister：管理 .bin（WAL 状态）和 .bin.snapshot（快照）
│       │                    #   - SaveState / LoadState：持久化 term / voteFor / log
│       │                    #   - SaveSnapshot / LoadSnapshot：持久化状态机快照
│       │                    #   - atomicWrite：临时文件 + rename 保证原子性
│       └── wal/             # WAL 日志目录（预留）
│
├── test/                    # 集成测试
│   ├── integration_test.go  # 完整集成测试套件
│   │                        #   - TestSnapshot_LocalTrigger：日志超阈值后快照触发与可读性
│   │                        #   - TestSnapshot_InstallSnapshot：停节点 → 写数据 → 重启 → 追快照
│   │                        #   - TestSnapshot_RestartRecovery：全集群重启后数据恢复
│   │                        #   - TestSnapshot_DataConsistency：多节点数据一致性验证
│   │                        #   - 辅助函数：startCluster / waitForLeader / leaderClient / kvClient
│   └── data/                # 测试运行时生成的持久化文件
│
├── scripts/                 # 构建与测试脚本
│   ├── build.sh             # 编译脚本
│   └── test.sh              # 测试运行脚本
│
├── start.sh                 # 一键编译并启动三节点集群
├── stop.sh                  # 一键停止集群进程
├── Makefile                 # 构建规则（预留）
├── bin/                     # 编译输出目录（.gitignore）
├── data/                    # 运行时持久化数据目录（.gitignore）
├── logs/                    # 运行时日志目录（.gitignore）
├── pkg/                     # 公共库包（预留）
├── client                   # 预编译的客户端二进制（可执行文件）
├── go.mod                   # Go 模块定义
└── go.sum                   # Go 依赖校验
```

## 核心架构与数据流

### 1. 启动流程

```
cmd/server/main.go
  └── config.Load(config.yaml)
  └── node.NewNode(cfg)
        ├── storage.NewPersister("data/raft-{id}.bin")
        ├── storage.NewMemoryStorage()
        ├── raft.NewRaft(id, transport, applyCh, persister)
        │     └── 从 Persister 恢复 term / voteFor / log / snapshot
        └── server.NewGPRCServer(raft, mem)
  └── n.Start()
        ├── 恢复 snapshot 到 MemoryStorage
        ├── raft.StartGRPC(raft_addr) → 启动 Raft 内部 gRPC
        ├── raft.Run() → 启动选举与心跳协程
        ├── go applyLoop() → 监听 applyCh
        └── server.RunGPRCServer(grpc_addr) → 启动对外 KV gRPC
```

### 2. 写入流程（Set / Delete）

```
Client → KV gRPC (server/grpc_server.go)
  └── Set/Delete
        ├── 构造 protocol.Command → JSON
        └── raft.Propose(data)
              └── Leader 追加本地日志 + persist()
              └── transport.ReplicateLog() → 并行发送到各 Follower
                    └── AppendEntries RPC
              └── 多数派确认 → advanceCommitIndex() → applyCh
  └── applyLoop (node/node.go)
        └── JSON → Command → handler.Dispatch → MemoryStorage.Set/Delete
```

### 3. 读取流程（Get）

```
Client → KV gRPC Get
  └── 直接查询 MemoryStorage（本地读，不经过 Raft）
```

### 4. 快照流程

**本地快照触发：**
```
raft.applyLoop 检测到 len(log) > 1000
  └── applyCh <- {IsSnapshot: true}
  └── node.applyLoop 收到快照消息
        ├── MemoryStorage.Serialize() → gob 编码
        ├── Persister.SaveSnapshot(data, lastApplied)
        └── raft.TrimLog(lastApplied) → 截断已快照的日志
```

**落后节点追平（InstallSnapshot）：**
```
Leader 发送 AppendEntries 发现 Follower nextIndex <= log[0].Index
  └── transport.SendInstallSnapshot()
  └── node.sendSnapshot()
        ├── Persister.LoadSnapshot()
        └── KVGRPCServer.SendSnapshot() → InstallSnapshot RPC
  └── Follower KV gRPC InstallSnapshot
        ├── MemoryStorage.LoadFromSnapshot(data)
        └── raft.InstallDone(lastIndex) → 更新 commit/applied，截断日志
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

- `server.grpc_addr`：对外提供 KV 服务的 gRPC 地址
- `server.raft_addr`：Raft 节点间通信的 gRPC 地址
- `server.node_id`：当前节点唯一标识
- `peers`：集群中其他节点的 Raft 地址和 KV 地址映射

## 注意事项

- `data/`、`logs/`、`bin/` 为运行时目录，已加入 `.gitignore`，请勿提交到版本控制。
- 当前为单 Raft 集群实现，未启用分片（shard）或多集群管理（meta）。
- 写操作（Set / Delete）必须通过 Leader 执行，否则会返回 `not leader` 错误。
- 读操作（Get）可直连任意节点，读取的是该节点本地已提交的状态机数据。
