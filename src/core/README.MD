开始写 Raft（Python 最小可运行版）

从现在开始我们进入编码训练。

你会得到一个可跑的 Raft 模拟器（不搞真实网络，先用消息队列模拟 RPC），逐步加功能：

第 1 版（今天目标）

只实现：Leader 选举

不实现：日志复制

你写完这版，就已经能看到：

随机超时

多轮选举

leader 稳定存在

leader 掉线后重新选举

第 6 题（代码题）
类型

代码（最小实现）

问题

用 Python 写一个 Raft 集群模拟器（3 节点），要求：

Node 状态：Follower/Candidate/Leader

字段：current_term, voted_for

RPC：RequestVote(term, candidate_id) 和响应

election timeout：随机 150~300ms（你可以用 tick 模拟，不用真实 sleep）

每轮 tick 推进时间

打印日志：谁在什么时候成为 leader（term=多少）

第一版的核心对象有哪些？

你只需要 3 类东西：

1）Node（节点）

每个节点是一个状态机，字段最少要有：

id

state：Follower / Candidate / Leader

current_term

voted_for

election_deadline：下一次超时点（随机生成）

votes_received：candidate 用

alive：方便你模拟 leader 掉线

2）Message（消息）

用 dataclass 最合适，至少需要：

src

dst

type：RequestVote / RequestVoteResp / AppendEntries（心跳先留接口）

term

payload

deliver_at：模拟延迟

3）Cluster（集群/模拟器）

负责：

维护所有节点

全局 tick

消息队列（按 deliver_at 分发）

运行主循环