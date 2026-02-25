---

# Raft Leader 选举模拟器

## 项目概述

该项目是 Raft 协议的简化实现，模拟了一个包含 3 个节点的 Raft 集群，节点通过消息队列来模拟 RPC 交互。这个版本实现了 Raft 协议的 **Leader 选举** 部分，使用随机的选举超时，模拟了节点超时后发起选举、节点成功选举为 Leader、Leader 掉线后重新选举的过程。

### 目标

* **实现 Leader 选举**：节点会通过发起选举和投票的方式选出一个 Leader。
* **模拟随机选举超时**：每个节点在等待 Leader 的心跳时会有随机的超时（150~300ms），超过超时时间节点会发起选举。
* **多轮选举**：模拟多轮选举，节点会在选举中获得投票，并在多数节点投票后成为 Leader。
* **Leader 稳定**：成功选举出的 Leader 会稳定存在，直到它掉线。
* **Leader 掉线后重新选举**：如果当前 Leader 掉线（`alive` 状态为 `False`），则会发起新的选举过程。

## 核心功能

### 1. **节点状态机**

每个节点有三个可能的状态：

* **Follower**：处于跟随者状态，等待来自 Leader 的心跳（`AppendEntries`）。
* **Candidate**：处于候选者状态，超时后发起选举，向其他节点请求投票。
* **Leader**：当候选者获得多数节点投票后，成为 Leader，并开始定期向其他节点发送心跳。

### 2. **节点字段**

每个节点包含以下字段：

* **id**：节点的唯一标识符。
* **state**：节点的状态（`Follower`、`Candidate`、`Leader`）。
* **current_term**：当前的 term，Raft 协议中每次选举会增加 term。
* **voted_for**：节点已经投票的目标节点（用于投票表决）。
* **election_deadline**：节点的选举超时时间，模拟选举超时。
* **votes_received**：作为候选人时，节点收到的投票。
* **alive**：表示节点是否存活，模拟 Leader 掉线。
* **heartbeat_deadline**：领导者的心跳超时时间。

### 3. **消息类型**

集群中的节点之间通过以下消息类型进行通信：

* **RequestVote**：请求投票的消息，候选节点向其他节点请求支持。
* **RequestVoteResponse**：投票响应，节点对 `RequestVote` 消息做出响应，表示是否同意投票给候选人。
* **AppendEntries**：领导者发送心跳消息。
* **AppendEntriesResponse**：领导者心跳响应。

### 4. **选举过程**

1. **节点超时**：`Follower` 和 `Candidate` 节点在超过选举超时时间后会发起选举。
2. **投票**：候选节点发送 `RequestVote` 消息请求投票。节点根据自己的日志和 `term` 来决定是否投票。
3. **当选 Leader**：当候选节点获得超过半数的投票后，成为集群的 Leader。
4. **心跳机制**：Leader 定期向集群发送 `AppendEntries` 消息，防止其他节点超时并发起新的选举。

---

## 代码结构

### 1. **Node（节点）类**

每个节点都是一个独立的状态机，负责执行选举逻辑和接收消息。

```python
class Node:
    def __init__(self, id: NodeID, current_term: TERM, state: NodeState, voted_for: NodeID | None, election_deadline: int, votes_received: set[NodeID], alive: bool):
        # 初始化节点
        pass

    def tick(self, now: int, cluster: "Cluster"):
        # 每个 tick 处理超时，发起选举等
        pass

    def on_message(self, message: RPCMessage, cluster: "Cluster"):
        # 处理接收到的消息
        pass

    def start_election(self, cluster: "Cluster"):
        # 启动选举过程
        pass

    def send_heartbeat(self, cluster: "Cluster"):
        # 发送心跳
        pass
```

### 2. **Message（消息）类**

用于封装节点之间的通信消息，包含消息类型、发送者、接收者、以及传递的内容。

```python
@dataclass
class RPCMessage:
    src: NodeID
    dst: NodeID
    type: RPCMessageType
    term: TERM
    payload: dict
    deliver_at: int
```

### 3. **Cluster（集群）类**

集群类负责管理节点、全局时钟推进以及消息传递。

```python
class Cluster:
    def __init__(self, nodes: list[Node]):
        # 初始化集群
        pass

    def send(self, message: RPCMessage):
        # 将消息加入消息队列
        pass

    def deliver(self):
        # 处理消息队列中的消息
        pass

    def tick(self):
        # 推进全局时钟并处理每个节点的 tick
        pass
```

---

## 运行方法

### 1. 安装要求

* Python 3.x

### 2. 运行代码

1. 克隆或下载该项目到本地。
2. 进入项目目录。
3. 运行以下命令启动模拟器：

```bash
python raft_simulation.py
```

### 3. 运行结果

运行时，你将看到类似如下的输出，展示每次选举发生的时刻以及哪个节点成为了 Leader：

```bash
Node 1 is starting election for term 1
Node 1 is now the leader for term 1
tick (101, {1: <__main__.Node object at 0x7f0000000000>, 2: <__main__.Node object at 0x7f0000000001>, 3: <__main__.Node object at 0x7f0000000002>})
```

---

## 进一步优化

1. **日志复制**：当前版本只实现了 Leader 选举，日志复制的功能将会在后续版本中添加。
2. **节点掉线与恢复**：可以进一步扩展模拟节点的故障和恢复过程。
3. **网络延迟**：可以引入模拟网络延迟来测试集群在不稳定网络环境下的行为。
4. **心跳机制**：尽管目前 Leader 发送心跳消息，但 `AppendEntries` 的日志复制部分尚未实现，后续将补充。

---

## 许可证

MIT 许可证。详情请参阅 [LICENSE](LICENSE) 文件。

---