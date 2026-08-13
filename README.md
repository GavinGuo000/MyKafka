# Kafka 学习版实现（具备集群、副本、高性能网络、持久化优化）

> 
> 构建一套贴近真实 Kafka 核心机制的学习实现，覆盖 **Broker 集群、Partition 多副本、ISR、Controller、Netty 高性能网络、LogSegment 分段日志、稀疏索引、PageCache 式刷盘控制、消费者组、offset 持久化**。本项目仍为学习用途，去掉生产级容错、复杂 Metrics、安全鉴权，核心机制完整保留。
> ：Java，网络层采用 Netty Reactor 模型；存储层实现分段日志 + 索引；集群基于简单 RPC 通信；元数据内存管理。

## 核心概念映射

表格

| 原生 Kafka | 实现 |
| --- | --- |
| Broker | 集群节点，Netty 服务，维护本地日志、副本状态 |
| Controller | 集群控制器，选主，管理 Topic 元数据、分区 Leader/ISR |
| Topic | 逻辑主题，由若干 Partition 组成 |
| Partition | 分区；1 个 Leader + N 个 Follower 副本；副本分布不同 Broker |
| Replica | 副本，Leader 处理读写；Follower 从 Leader 拉取日志同步 |
| ISR | 同步副本集合，Controller 维护；只有 ISR 内副本可选为 Leader |
| LogSegment | 日志段，大小阈值滚动；`.log`消息文件 + `.index`偏移索引 |
| OffsetIndex | 稀疏偏移索引，offset→文件物理 position，避免全量扫描日志 |
| 刷盘策略 | 配置刷盘间隔、刷盘消息数；优先 OS PageCache，非强制每次 write 刷盘 |
| Producer | 生产者，向 Partition‑Leader 发送消息，等待 ISR 副本确认应答 |
| ConsumerGroup | 消费者组，GroupCoordinator；offset 持久化到内部 Topic |
| Offset | 分区内逻辑偏移；消费位移持久存储，重启不丢失 |

> 
> 说明：学习版取舍

1. 不实现 ZooKeeper，Controller 承担元数据管理；节点间简单 RPC；无复杂会话超时检测。
2. 不实现网络压缩、事务、幂等生产者、ACL、完整监控。
3. 副本同步：Follower 主动轮询拉取 Leader 日志，模拟 Kafka 副本同步。
4. Controller 故障：简单手动切换，无自动故障转移完整选主流程。

---

# 项目结构

```
learn‑kafka/
└── src/main/java/com/learnkafka
    ├── cluster                     # 集群、Controller、副本管理
    │   ├── Controller.java         # 集群控制器：元数据、Leader分配、ISR维护
    │   ├── BrokerNode.java         # Broker节点元数据 id/host/port/logDir
    │   ├── Replica.java            # 副本对象：副本角色(Leader/Follower)、归属分区、同步状态
    │   ├── IsrManager.java         # ISR集合维护，判断副本是否同步
    │   └── ClusterMetadata.java    # 全集群元数据快照
    ├── broker
    │   ├── KafkaBroker.java        # Broker主入口，启动Netty，加载本地副本
    │   ├── TopicManager.java       # Topic管理，创建分区与副本分配
    │   ├── Partition.java          # 分区，持有Leader副本，读写入口
    │   ├── LocalReplica.java       # Broker本地副本实现，读写分段日志
    │   └── FollowerSyncTask.java   # Follower后台任务：拉取Leader日志做副本同步
    ├── storage                     # 存储层：分段日志、索引、刷盘策略
    │   ├── LogSegment.java         # 日志段：log文件 + offset索引文件
    │   ├── OffsetIndex.java        # 稀疏偏移索引 offset -> 文件position
    │   ├── LogManager.java         # 日志管理器：segment滚动、清理、查找offset
    │   └── FlushPolicy.java        # 刷盘策略：基于消息数量、时间间隔控制fsync
    ├── model                       # 数据模型、协议
    │   ├── MessageRecord.java      # 消息记录 key/value/timestamp/logOffset
    │   ├── ProduceRequest.java     # 生产请求
    │   ├── ProduceResponse.java
    │   ├── FetchRequest.java       # 拉取请求（消费/副本同步复用）
    │   ├── FetchResponse.java
    │   ├── MetadataRequest.java
    │   └── RpcCode.java            # RPC请求码枚举
    ├── net                         # Netty高性能网络层 Reactor
    │   ├── server
    │   │   ├── KafkaNettyServer.java    # Netty服务端，boss/worker线程池
    │   │   ├── RequestHandler.java      # 请求分发：生产、拉取、元数据
    │   │   └── ServerChannelHandler.java
    │   └── client
    │       ├── KafkaNettyClient.java    # 集群RPC客户端（Broker之间通信）
    │       └── ClientChannelHandler.java
    ├── producer
    │   └── KafkaProducer.java      # 生产者：寻址Partition‑Leader，发送ProduceRequest，等待ISR应答
    ├── consumer
    │   ├── GroupCoordinator.java   # 消费者组协调器，offset持久化管理
    │   └── KafkaConsumer.java      # 消费者，加入组、分配分区、拉取消息、提交offset
    ├── util
    │   └── FileUtil.java
    └── MainClusterTest.java        # 集群测试入口：启动3个Broker，Controller，生产消费、副本同步测试
```

## 模块职责说明

### 一、cluster 集群模块

#### 1. BrokerNode

描述集群中一个 Broker 实例：brokerId、host、port、本地日志目录。集群所有节点在 Controller 注册。

#### 2. Replica

副本对象：归属 topic‑partition，副本所在 brokerId，角色`Leader/Follower`；记录副本的`highWatermark(HW)`高水位、`logEndOffset(LEO)`日志末端偏移。

- LEO：副本本地已写入的最大 offset。
- HW：已被 ISR 集合全部副本确认同步完成的 offset，消费者只能读到 HW 之前消息。

#### 3. IsrManager

维护每个分区 ISR 集合：

- Follower 副本同步落后超过阈值，则移出 ISR；追上后重新加入 ISR。
- 生产消息时，等待 ISR 集合全部副本完成同步才返回成功（对应 Kafka `acks=‑1`）。

#### 4. Controller

集群单点控制器：

1. 维护全集群元数据：Broker 列表、Topic、Partition 副本分配、每个分区 Leader、ISR 集合。
2. 创建 Topic 时执行副本分配：副本分散到不同 Broker 节点。
3. 分区 Leader 选举：当 Leader 节点不可用，从 ISR 集合选新 Leader。
4. 将元数据推送给各个 Broker 节点。

#### 5. ClusterMetadata

内存快照，供 Broker、Producer、Consumer 查询元数据：根据 topic+partition 查找 Leader 所在 Broker。

### 二、broker Broker 业务模块

#### 1. KafkaBroker

Broker 启动入口：

1. 初始化本地日志目录；加载磁盘上已有的 LogSegment，恢复本地副本 LEO。
2. 启动 Netty 服务端，监听端口。
3. 如果本节点被选为 Controller，则启动 Controller 实例。
4. Follower 副本启动后台`FollowerSyncTask`定时向 Leader 发送 FetchRequest 拉取日志，执行副本同步。

#### 2. TopicManager

- createTopic (topic, partitionNum, replicationFactor)：创建 Topic，指定分区数、副本因子；调用 Controller 执行副本分配到不同 Broker。
- 每个 Partition 有一个 Leader 副本，其余为 Follower 副本。

#### 3. Partition

分区逻辑对象，读写只走 Leader 副本。

- appendRecords：写入一批消息到 Leader 本地副本；更新 LEO；等待 ISR 副本同步推进 HW。
- fetchRecords：根据 offset 读取消息，不能超过高水位 HW。

#### 4. LocalReplica

Broker 上的本地副本实现，委托`LogManager`做存储读写。

- 写消息：追加到日志段；达到滚动阈值触发新建 LogSegment。
- 读消息：根据 offset，借助 OffsetIndex 定位到 LogSegment 内部物理位置读取消息。

#### 5. FollowerSyncTask

Follower 副本后台线程任务：

1. 向 Leader 发送 FetchRequest，携带 Follower 当前 LEO。
2. Leader 返回一批消息数据。
3. Follower 将消息写入本地日志，更新本地 LEO。
4. IsrManager 根据同步延迟，判断是否保留在 ISR。

### 三、storage 存储层（持久化刷盘优化）

#### 1. LogSegment

一个日志段由两个文件：

- `xxx.log`：二进制消息记录；多条消息顺序追加写入。
- `xxx.index`：稀疏偏移索引，存储 `(offset, filePosition)`，只间隔记录部分 offset，节省索引空间。
- 触发滚动条件：日志文件大小达到阈值；新建下一个 LogSegment。

#### 2. OffsetIndex

稀疏索引：不保存每一条 offset，间隔采样。查找消息时，先通过索引快速定位候选 segment 和文件大概位置，再顺序向后扫描少量数据，避免全量扫描整个大日志文件。

#### 3. LogManager

管理该 Broker 上全部 LogSegment 集合：

- append：写入消息，判断是否触发 segment 滚动。
- lookupSegment (offset)：根据目标 offset，找到对应的 LogSegment。
- deleteSegments：简单日志清理，删除旧 segment（模拟日志保留时间策略）。

#### 4. FlushPolicy 刷盘策略

模拟 Kafka 基于 PageCache 刷盘机制，**不每次写就 fsync**。
两个触发条件满足其一执行 fsync 刷盘到磁盘：

1. 累计写入消息条数达到配置阈值 `flush.messages`。
2. 距离上一次刷盘时间超过时间阈值 `flush.ms`。

> 
> 数据先停留在操作系统 PageCache；崩溃存在丢失 PageCache 未刷盘数据风险，和原生 Kafka 行为一致。

### 四、net 网络层 Netty Reactor 高性能网络

- 采用 Netty 主从 Reactor：1 个 Boss 线程接收连接；多个 Worker 线程处理 IO 读写。
- 自定义简单二进制 RPC 协议（学习简化版，不兼容真实 Kafka 协议）。
- `KafkaNettyServer`：Broker 服务端；收到请求交由`RequestHandler`分发处理生产、拉取、元数据查询。
- `KafkaNettyClient`：Broker 之间 RPC 客户端，用于 Controller 推送元数据、Follower 向 Leader 拉取副本数据。

### 五、model 模型与 RPC

- `MessageRecord`：单条消息，包含 logOffset、timestamp、key、value。
- `ProduceRequest`：生产者发送请求，携带 topic‑partition，多条 record，acks 配置。
- `FetchRequest`：复用，两种场景：①消费者拉取消息；②Follower 副本向 Leader 拉取日志同步。
- RPC 流转：Producer → NettyClient → Broker NettyServer → RequestHandler → Partition 业务处理；应答沿原路返回。

### 六、producer 生产者 KafkaProducer

1. 向集群任意 Broker 请求元数据，获取目标 topic‑partition 对应的 Leader Broker 地址。
2. 组装 ProduceRequest 发送到 Leader。
3. 等待应答：acks=-1 时等待 ISR 全部副本完成同步，再返回成功；失败做简单重试。

### 七、consumer 消费者模块

#### 1. GroupCoordinator

- 消费者组协调器，运行在 Broker 上。
- offset 持久化：消费位移存储在内部系统 Topic `__consumer_offsets`，和普通消息一样持久化到日志文件，重启 Broker 不会丢失 offset。
- 简化实现：组内分区分配、rebalance 重平衡逻辑。

#### 2. KafkaConsumer

1. 加入消费者组，由 GroupCoordinator 分配 partition。
2. 根据元数据找到 Partition 的 Leader 节点。
3. 发送 FetchRequest 拉取消息；处理业务逻辑后提交 offset，offset 写入系统 Topic 持久化。

### 八、MainClusterTest 集群测试入口

测试流程：

1. 启动 3 个 Broker 节点（id=0,1,2，不同端口，不同本地日志目录）。
2. 指定 Broker‑0 作为 Controller。
3. 创建 Topic，分区数 2，副本因子 3。
4. 启动生产者循环发送消息。
5. 观察 Follower 后台同步任务，ISR 集合更新，HW 推进。
6. 启动消费者组消费消息，提交 offset。
7. 关闭 Leader 节点，Controller 执行 Leader 选举，新 Leader 继续读写，验证副本高可用。

# 关键运行机制流程

## 1. 消息生产完整流程

1. Producer 请求元数据，获取 Partition Leader 所在 Broker。
2. Producer 发送 ProduceRequest 到 Leader Broker。
3. Leader 的 Partition 接收消息，写入本地 LogSegment，更新 Leader 的 LEO。
4. Follower 副本通过 FollowerSyncTask 拉取 Leader 日志，写入各自本地副本，更新 Follower‑LEO。
5. IsrManager 监控所有 ISR 副本的 LEO；当全部 ISR 副本 LEO 追上，推进分区 HW。
6. acks=-1 条件满足，Leader 返回 ProduceResponse 成功给生产者。

## 2. 消息消费流程

1. Consumer 加入消费组，GroupCoordinator 分配分区。
2. Consumer 查询元数据拿到分区 Leader。
3. Consumer 发送 FetchRequest 携带当前提交 offset。
4. Leader Partition 读取消息，返回不超过 HW 的消息集合。
5. Consumer 处理业务，提交 offset；offset 持久写入`__consumer_offsets`系统 topic。

## 3. 副本 Leader 故障切换流程

1. Leader Broker 节点下线。
2. Controller 感知节点下线。
3. 从该分区 ISR 集合中挑选一个副本作为新 Leader。
4. 更新集群元数据，广播元数据到全部 Broker。
5. Producer/Consumer 重新拉取元数据，连接新 Leader 继续读写。

# 与真实 Kafka 差异点（学习思考）

1. **元数据存储**：真实 Kafka 元数据存储在 KRaft（早期 ZK）；学习版 Controller 内存维护元数据，重启元数据丢失。
2. **网络协议**：真实 Kafka 使用标准化二进制协议；学习版为简化自定义二进制 RPC。
3. **KRaft/ZK**：本实现 Controller 内存选主，没有完整 Raft 一致性；仅学习副本、ISR 概念。
4. **日志清理**：仅简单 segment 删除，缺少日志压缩 (log compaction)。
5. **生产者**：缺少批量压缩、幂等、事务。
6. **重平衡**：消费者组 rebalance 做简化，缺少完整的心跳、会话超时。
7. **可靠性**：PageCache 刷盘由 OS 控制，崩溃存在未刷盘数据丢失，和原生 Kafka 一致。

# 拓展练习

1. 实现 Controller 元数据持久化，Controller 重启不丢失集群元数据。
2. 实现日志压缩 Log Compaction。
3. 实现生产者幂等、事务语义。
4. 完善消费者组心跳与会话超时机制。
5. 增加监控指标：分区 LEO、HW、ISR 状态、副本同步延迟。