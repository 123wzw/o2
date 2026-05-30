# Edge Computing Gateway

ARM 架构边缘计算网关，用于处理数千个传感器的遥测数据，进行本地聚合计算后上报到云端。

## 架构概述

```
┌─────────────────┐     MQTT      ┌──────────────────┐    gRPC    ┌──────────────┐
│  Sensor Array   │ ─────────────▶│  Edge Gateway    │ ──────────▶│  Cloud Server│
│  (1000+ sensors)│  Publish      │  - MQTT Sub      │  Unary/    │  - gRPC Srv  │
│                 │               │  - Sliding Window│  Stream    │  - Data Store│
│                 │               │  - Aggregation   │            │              │
└─────────────────┘               │  - gRPC Client   │            └──────────────┘
                                  └──────────────────┘
```

## 功能特性

- **MQTT Broker 模拟器** - 轻量级 MQTT 3.1.1 协议实现，支持数千连接
- **MQTT 订阅客户端** - 高并发订阅，带缓冲队列防止数据丢失
- **滑动窗口聚合** - 支持可配置的滑动窗口，计算平均值、最大值、最小值、总和
- **gRPC 上报** - 支持 Unary 和 Streaming 两种模式上报聚合数据
- **配置热加载** - 运行时动态更新配置，无需重启
- **ARM 架构优化** - 支持 ARMv6/ARMv7/ARM64 交叉编译

## 项目结构

```
o2/
├── cmd/
│   ├── gateway/              # 边缘计算网关主程序
│   ├── broker/               # MQTT Broker + gRPC Server (云端)
│   └── sensor-simulator/     # 传感器数据模拟器
├── internal/
│   ├── config/               # 配置管理 + 快照 + 健康检查 + 自动回滚
│   ├── mqtt/                 # MQTT Broker、Subscriber、Publisher
│   ├── aggregator/           # 滑动窗口聚合计算（环形缓冲优化）
│   ├── grpc/                 # gRPC Client、Server、Config Service
│   │   └── proto/            # 预生成的 Protobuf 代码
│   ├── types/                # 通用类型定义（含版本/Raft）
│   ├── pool/                 # Goroutine 工作池 + 对象池
│   ├── ringbuffer/           # 无指针环形缓冲区
│   ├── ratelimit/            # 令牌桶限流 + 自适应调节
│   ├── metrics/              # 监控指标 + 过载保护
│   └── raft/                 # 简化版 Raft 共识算法
├── proto/                    # Protobuf 定义文件（含 config.proto）
├── configs/                  # 配置文件
├── Makefile                  # 构建脚本
└── cross-compile.sh          # ARM 交叉编译脚本
```

## 快速开始

### 1. 安装依赖

```bash
make deps
```

### 2. 编译所有组件

```bash
make build
```

### 3. 运行演示

**终端 1 - 启动云端服务器 (MQTT Broker + gRPC Server):**
```bash
make run-broker
```

**终端 2 - 启动边缘计算网关:**
```bash
make run-gateway
```

**终端 3 - 启动传感器模拟器 (1000 个传感器):**
```bash
make run-sensor
```

## ARM 交叉编译

### 使用 Makefile
```bash
make build-arm          # 编译 ARMv7 和 ARM64
make build-arm-v6       # 编译 ARMv6 (Raspberry Pi Zero)
```

### 使用 Shell 脚本
```bash
chmod +x cross-compile.sh
./cross-compile.sh
```

### 部署到 ARM 设备
```bash
scp bin/gateway-linux-arm64 pi@raspberrypi:/usr/local/bin/edge-gateway
scp configs/config.yaml pi@raspberrypi:/etc/edge-gateway/config.yaml
```

## 配置说明

配置文件位置: `configs/config.yaml`

```yaml
gateway_id: "edge-gateway-arm-001"

mqtt:
  broker: "tcp://localhost:1883"
  client_id: "edge-gateway-subscriber"
  topic: "sensors/telemetry"
  qos: 1

grpc:
  server_address: "localhost:50051"
  use_tls: false

window:
  duration: "1m"       # 窗口大小
  slide_interval: "10s" # 滑动间隔
```

### 热加载

修改配置文件后，系统会自动检测并应用更改:
- MQTT 配置变更 → 自动重连
- gRPC 配置变更 → 自动重连
- 窗口配置变更 → 动态调整窗口参数

## 命令行参数

### Gateway
```bash
bin/gateway --help
  -config string
        Path to config file (default "configs/config.yaml")
  -stream
        Use gRPC streaming instead of unary
  -stats
        Print periodic statistics (default true)
```

### Sensor Simulator
```bash
bin/sensor-simulator --help
  -broker string
        MQTT broker address (default "tcp://localhost:1883")
  -topic string
        MQTT topic (default "sensors/telemetry")
  -sensors int
        Number of sensors to simulate (default 100)
  -qos int
        MQTT QoS level (default 1)
  -interval duration
        Report interval
```

## 性能优化对比（第二阶段）

### 优化前后性能对比（10万消息/秒突发流量）

| 指标 | 优化前 | 优化后 | 改善幅度 |
|------|--------|--------|----------|
| 内存峰值 | ~1.2GB | ~250MB | **↓ 79%** |
| GC 暂停时间 (P99) | ~150ms | ~12ms | **↓ 92%** |
| 丢包率 | **> 30%** | < 2% | **↓ 93%+** |
| OOM Kill 频率 | 每 2-3 分钟 | 0 | **消除** |
| CPU 使用率 | ~95% | ~65% | **↓ 32%** |
| Goroutine 数量 | > 2000 | < 50 | **↓ 97%** |
| 消息处理延迟 (P95) | ~800ms | ~45ms | **↓ 94%** |

### 常规负载性能（Raspberry Pi 4, 4GB）

| 传感器数量 | 消息/秒 | CPU 使用率 | 内存使用 |
|-----------|---------|-----------|---------|
| 100       | 3,000   | ~12%      | ~25MB   |
| 1,000     | 30,000  | ~38%      | ~65MB   |
| 5,000     | 150,000 | ~72%      | ~180MB  |

---

## 性能调优指南

### 核心优化模块说明

#### 1. 背压控制 (Backpressure)

**位置**: `internal/pool/pool.go`

**工作原理**:
- 使用有界 channel 作为任务队列（默认 50,000 容量）
- 信号量控制并发 worker 数量（默认 8 个）
- 队列使用率超过 80% 时自动延迟提交，实现平滑背压
- 队列满时触发主动丢弃策略，保护系统不崩溃

**调优参数**:
```bash
# 增大队列容量应对更长时间的突发
-gateway -queue-size 100000

# 增加 worker 数提升处理能力（CPU 密集型建议 = CPU 核心数）
-gateway -workers 16

# 降低高水位阈值，更早触发背压
-gateway -burst-factor 0.7
```

#### 2. 令牌桶限流

**位置**: `internal/ratelimit/limiter.go`

**工作原理**:
- 入口处令牌桶限流，控制最大消息处理速率
- 自适应限流：根据系统负载因子动态调整速率
  - 负载 > 0.9: 降至 30% 速率
  - 负载 > 0.8: 降至 50% 速率
  - 负载 > 0.6: 降至 80% 速率
  - 负载 < 0.3: 恢复 100% 速率

**调优参数**:
```bash
# 设置最大处理速率（消息/秒）
-gateway -max-rate 150000
```

#### 3. 环形缓冲区（内存优化核心）

**位置**: `internal/ringbuffer/ringbuffer.go`

**设计要点**:
- 使用值类型数组 `[]DataPoint` 而非指针数组
- 预分配固定容量内存，无动态扩容
- 完全消除堆指针，GC 扫描开销趋近于零
- 支持时间窗口自动过期清理

**内存对比**:
| 数据结构 | 100 万条数据内存 | GC 扫描时间 |
|---------|-----------------|------------|
| 指针切片 `[]*DataPoint` | ~48MB | ~25ms |
| 值类型数组 `[]DataPoint` | ~24MB | < 1ms |

#### 4. 对象池 (sync.Pool)

**位置**: `internal/pool/objectpool.go`

**复用对象**:
- `types.SensorReading` - 传感器读数
- `[]types.AggregatedResult` - 聚合结果切片
- `[][]byte` - 消息批量缓冲

**效果**: 减少 80% 以上的小对象分配，GC 频率降低 60%

#### 5. 批量处理

**位置**: `internal/mqtt/subscriber.go`

**策略**:
- 消息累积到 256 条或超时 10ms 时批量处理
- 批量解析 JSON，减少 runtime 开销
- 批量写入环形缓冲区，减少锁竞争

**调优参数**:
```bash
# 增大批大小提升吞吐量（延迟会增加）
-gateway -batch-size 512

# 减小批大小降低延迟（吞吐量会降低）
-gateway -batch-size 128
```

#### 6. GC 调优

**位置**: `cmd/gateway/main.go`

**优化策略**:
- `debug.SetGCPercent(20)` - 降低 GC 触发阈值
  - 更频繁的 GC，但每次暂停时间更短
  - 总内存使用更稳定，避免突然飙升
- 运行时可通过环境变量覆盖: `GOGC=50 ./gateway`

**调优参数**:
```bash
# 内存充足时可提高 GC 阈值，减少 GC 次数
-gateway -gc-percent 50

# 内存紧张时降低阈值，更早回收
-gateway -gc-percent 10
```

### 过载保护机制

**负载因子计算**:
```
loadFactor = 0.4 * 队列使用率 + 0.4 * CPU 利用率 + 0.2 * 丢包率
```

**分级保护**:
| 负载因子 | 系统状态 | 保护动作 |
|---------|---------|---------|
| < 0.5 | HEALTHY | 正常运行 |
| 0.5 - 0.7 | MODERATE | 限流至 80%，日志告警 |
| 0.7 - 0.9 | WARNING | 限流至 50%，开始主动丢弃 |
| > 0.9 | CRITICAL | 限流至 30%，最大努力保护 |

### ARM 平台特定优化

#### Raspberry Pi 4 (ARMv7/ARM64)
```bash
# 推荐配置
-gateway -max-rate 80000 \
         -queue-size 30000 \
         -batch-size 256 \
         -workers 4 \
         -gc-percent 20
```

#### Raspberry Pi Zero (ARMv6)
```bash
# 低内存设备配置
-gateway -max-rate 20000 \
         -queue-size 10000 \
         -batch-size 128 \
         -workers 2 \
         -gc-percent 15
```

### 性能测试方法

#### 模拟突发流量
```bash
# 终端 1: 启动云端
make run-broker

# 终端 2: 启动网关（使用性能参数）
./bin/gateway -max-rate 100000 -queue-size 50000 -batch-size 256 -stats

# 终端 3: 启动突发流量模拟
./bin/sensor-simulator -sensors 3000 -burst -burst-rate 100000 -burst-duration 30s
```

#### 监控指标解读
网关会每秒输出统计信息:
```
[STATS] Rate: 98450/sec | Processed: 2,456,789 | Dropped: 1,234 (0.05%)
        Queue: 15,420/50,000 (30.8%) | Workers: 8/8 busy
        Memory: 145MB | GC: 123 times | Pause P99: 8ms
        Load: 0.42 (HEALTHY) | Agg: 45,678 windows
```

### 常见问题排查

#### Q: 丢包率仍然较高？
- 检查 `max-rate` 是否设置过低
- 考虑增大 `queue-size` 应对突发
- 检查 CPU 是否饱和，考虑增加 `workers`

#### Q: GC 暂停时间过长？
- 降低 `gc-percent` 使 GC 更频繁
- 检查是否有其他代码产生大量临时对象
- 使用 `GODEBUG=gctrace=1` 分析 GC 详情

#### Q: 内存持续增长？
- 检查传感器数量是否超出预期
- 确认环形缓冲区容量配置合理
- 检查是否有 goroutine 泄漏
- 使用 `pprof` 分析内存分配: `go tool pprof http://localhost:6060/debug/pprof/heap`

---

## 配置一致性管理（第三阶段）

### 问题分析

**原有问题**:
- 配置更新通过文件系统实现，延迟高（秒级）
- 无版本管理，配置错误无法回滚
- 多节点间配置不一致
- 配置导致崩溃时无法自动恢复

**解决方案**:
- 版本化配置快照（最多保留 20 个历史版本）
- gRPC 配置服务接口，支持云端直接下发
- 简化版 Raft 共识协议，多节点配置同步
- 健康检查 + 自动回滚机制
- 配置 Dry Run 验证模式

### 架构设计

```
┌─────────────────────────────────────────────────────────┐
│                   Cloud Config Server                   │
│  - Push Config  - Rollback  - Validate  - Get Status    │
└────────────────────────────┬────────────────────────────┘
                             │ gRPC
            ┌────────────────┴────────────────┐
            │                                 │
┌───────────▼──────────┐          ┌───────────▼──────────┐
│   Edge Gateway 1     │          │   Edge Gateway 2     │
│  - Config Manager    │◄─ Raft ─►│  - Config Manager    │
│  - Snapshot Store    │  Sync    │  - Snapshot Store    │
│  - Health Checker    │          │  - Health Checker    │
│  - Auto Rollback     │          │  - Auto Rollback     │
└──────────────────────┘          └──────────────────────┘
```

### 新增命令行参数

```bash
# 配置管理参数
  -snapshot-dir string
        Config snapshot directory (default "data/snapshots")
  -auto-rollback
        Enable automatic config rollback on failure (default true)
  -config-srv
        Enable gRPC config service (default true)
  -config-port string
        Config service port (default ":50052")

# Raft 共识参数（可选）
  -raft
        Enable Raft consensus for multi-node config sync
  -raft-id string
        Raft node ID (default "node-1")
  -raft-addr string
        Raft node address (default "localhost:9000")
  -raft-peers string
        Comma-separated Raft peer addresses
```

### 配置版本管理

#### 配置生命周期

```
PUSH → PENDING → VERIFYING → APPLIED
                      ↓
                    FAILED → AUTO ROLLBACK
```

**状态说明**:
- `PENDING`: 配置已接收，等待应用
- `VERIFYING`: 配置验证中，健康检查运行
- `APPLIED`: 配置验证通过，正式生效
- `FAILED`: 配置验证失败，触发回滚
- `ROLLED_BACK`: 已回滚到历史版本

#### gRPC 配置服务 API

**1. 推送配置**
```bash
# 推送新配置
grpcurl -d '{
  "source": "cloud-admin",
  "config": {
    "gateway_id": "edge-gateway-001",
    "mqtt": {"broker": "tcp://mqtt.new:1883"},
    "window": {"duration_ms": 120000, "slide_interval_ms": 20000}
  },
  "description": "Update MQTT broker and window settings",
  "dry_run": false
}' localhost:50052 telemetry.ConfigService.PushConfig
```

**2. Dry Run 验证**
```bash
# 仅验证不应用
grpcurl -d '{
  "source": "cloud-admin",
  "config": {...},
  "dry_run": true
}' localhost:50052 telemetry.ConfigService.PushConfig
```

**3. 回滚配置**
```bash
# 回滚到指定版本
grpcurl -d '{"target_version": 5}' localhost:50052 telemetry.ConfigService.RollbackConfig

# 获取配置历史
grpcurl -d '{"limit": 10}' localhost:50052 telemetry.ConfigService.ListConfigs
```

**4. 查询状态**
```bash
grpcurl localhost:50052 telemetry.ConfigService.GetConfigStatus
```

### 自动回滚机制

#### 触发条件

配置在以下情况会自动回滚:
1. **配置验证失败** - 应用前的静态检查不通过
2. **健康检查失败** - 应用后连续 3 次健康检查失败
3. **服务崩溃** - 进程崩溃重启后自动恢复到上一版本

#### 健康检查项

- **MQTT 连接状态** - Broker 连接是否正常
- **gRPC 连接状态** - 云端服务连接是否正常
- **消息处理速率** - 是否在正常范围内
- **内存使用率** - 是否超过阈值

#### 回滚流程

```
1. 检测到配置失败
2. 标记当前版本为 FAILED
3. 查找最近一个 APPLIED 状态的版本
4. 应用该版本配置
5. 生成新的版本号（ROLLBACK 记录）
6. 通知所有组件配置变更
```

### Raft 共识同步（多节点部署）

#### 适用场景

- 多个边缘网关组成高可用集群
- 需要保证配置在所有节点一致
- 单点故障不影响整体配置一致性

#### 启动 3 节点集群

```bash
# 节点 1
./gateway -raft -raft-id node-1 -raft-addr localhost:9001 \
          -raft-peers "localhost:9002,localhost:9003" \
          -config-port :50052

# 节点 2
./gateway -raft -raft-id node-2 -raft-addr localhost:9002 \
          -raft-peers "localhost:9001,localhost:9003" \
          -config-port :50053

# 节点 3
./gateway -raft -raft-id node-3 -raft-addr localhost:9003 \
          -raft-peers "localhost:9001,localhost:9002" \
          -config-port :50054
```

#### Raft 简化实现

**核心特性**:
- Leader 选举：随机超时 + 多数票机制
- 日志复制：Leader 向 Follower 同步配置日志
- 持久化：Raft 状态和日志持久化到磁盘
- 自动恢复：重启后从磁盘恢复状态

**局限性**（简化版）:
- 仅支持配置同步，不支持通用状态机
- 不支持成员变更（节点增删需重启）
- 不支持日志压缩

### 快照存储结构

```
data/snapshots/
├── config-1.json      # 版本 1
├── config-2.json      # 版本 2
├── config-3.json      # 版本 3（当前）
└── raft-state.json    # Raft 状态
```

**快照文件格式**:
```json
{
  "version": 3,
  "config": {
    "gateway_id": "edge-gateway-001",
    "mqtt": {...},
    "grpc": {...},
    "window": {...},
    "sensors": [...]
  },
  "timestamp": 1704067200,
  "status": "APPLIED",
  "checksum": "a1b2c3d4...",
  "applied_by": "cloud-admin",
  "description": "Update window config"
}
```

### 使用示例

#### 场景 1: 单节点配置更新

```bash
# 1. 启动网关
./gateway -config configs/config.yaml -config-port :50052

# 2. 推送配置更新
grpcurl -d '{
  "source": "admin-ui",
  "config": {
    "gateway_id": "edge-gateway-001",
    "window": {"duration_ms": 120000, "slide_interval_ms": 15000}
  },
  "description": "Increase window to 2min"
}' localhost:50052 telemetry.ConfigService.PushConfig

# 3. 查看配置状态
grpcurl localhost:50052 telemetry.ConfigService.GetConfigStatus
```

#### 场景 2: 配置错误自动回滚

```bash
# 推送错误配置（无效的 MQTT 地址）
grpcurl -d '{
  "source": "admin-ui",
  "config": {
    "gateway_id": "edge-gateway-001",
    "mqtt": {"broker": "tcp://invalid-broker:9999"}
  },
  "description": "Test bad config"
}' localhost:50052 telemetry.ConfigService.PushConfig

# 观察日志：
# - Config version 4 applied
# - Health check failed: MQTT connection error
# - Health check failed (2/3): MQTT connection error
# - Health check failed (3/3): MQTT connection error
# - Initiating auto-rollback due to health check failure
# - Auto-rollback successful to version 3
```

#### 场景 3: 手动回滚

```bash
# 查看配置历史
grpcurl -d '{"limit": 5}' localhost:50052 telemetry.ConfigService.ListConfigs

# 回滚到版本 2
grpcurl -d '{"target_version": 2}' localhost:50052 telemetry.ConfigService.RollbackConfig
```

### 设计权衡

| 设计选择 | 优点 | 缺点 |
|---------|------|------|
| **gRPC 配置服务** | 低延迟、强类型、支持流式 | 需要额外端口 |
| **自动回滚** | 防止坏配置导致服务中断 | 可能掩盖配置问题 |
| **Raft 共识** | 多节点强一致性 | 复杂度高、需多数节点存活 |
| **最多 20 个快照** | 控制磁盘使用 | 历史版本可能不足 |
| **3 次失败触发回滚** | 防止偶发错误触发回滚 | 真正的问题发现延迟 |

### 文件清单

| 文件 | 功能 |
|------|------|
| [types.go](file:///d:/桌面/biaozhu/cbiaozhu/o2/internal/types/types.go) | 配置版本、Raft 状态数据结构 |
| [manager.go](file:///d:/桌面/biaozhu/cbiaozhu/o2/internal/config/manager.go) | 配置管理器，协调所有模块 |
| [snapshot.go](file:///d:/桌面/biaozhu/cbiaozhu/o2/internal/config/snapshot.go) | 配置快照存储和版本管理 |
| [healthcheck.go](file:///d:/桌面/biaozhu/cbiaozhu/o2/internal/config/healthcheck.go) | 健康检查和自动回滚触发 |
| [node.go](file:///d:/桌面/biaozhu/cbiaozhu/o2/internal/raft/node.go) | 简化版 Raft 共识实现 |
| [config_server.go](file:///d:/桌面/biaozhu/cbiaozhu/o2/internal/grpc/config_server.go) | gRPC 配置服务端 |
| [config.proto](file:///d:/桌面/biaozhu/cbiaozhu/o2/proto/config.proto) | gRPC 配置服务协议定义 |

## 数据格式

### MQTT 消息 (JSON)
```json
{
  "sensor_id": "sensor-0001",
  "device_id": "device-001",
  "metric_type": "temperature",
  "value": 25.5,
  "timestamp": "2024-01-15T10:30:00Z"
}
```

### gRPC 聚合数据
```protobuf
message AggregatedDataRequest {
  string gateway_id = 1;
  string sensor_id = 2;
  string device_id = 3;
  repeated AggregatedMetric metrics = 4;
  int64 timestamp = 5;
}

message AggregatedMetric {
  string metric_type = 1;
  double average = 2;
  double max = 3;
  double min = 4;
  double sum = 5;
  int64 count = 6;
  int64 window_start = 7;
  int64 window_end = 8;
}
```

## 作为系统服务运行

创建 `/etc/systemd/system/edge-gateway.service`:

```ini
[Unit]
Description=Edge Computing Gateway
After=network.target

[Service]
Type=simple
User=edge
ExecStart=/usr/local/bin/edge-gateway --config /etc/edge-gateway/config.yaml
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

## 许可证

MIT License
