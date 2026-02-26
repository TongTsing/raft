import dataclasses
import json
import os
import random
import signal
import time
from typing import NewType
from enum import Enum


# =========================
# 基础类型定义
# =========================

NodeID = NewType('NodeID', int)
TERM = NewType('TERM', int)


# 节点状态
# FOLLOWER 被动状态
# CANDIDATE 发起选举
# LEADER 负责发送心跳
class NodeState(Enum):
    FOLLOWER = 2
    CANDIDATE = 1
    LEADER = 0


# RPC 消息类型
class RPCMessageType(Enum):
    RequestVote = 'RequestVote'
    RequestVoteResp = 'RequestVoteResp'
    AppendEntries = 'AppendEntries'
    AppendEntriesResp = 'AppendEntriesResp'


# =========================
# Node 基础状态
# =========================

@dataclasses.dataclass
class NodeBase(object):
    id: NodeID
    state: NodeState
    current_term: TERM
    voted_for: NodeID | None
    election_deadline: int
    votes_received: set[NodeID]
    alive: bool


# =========================
# RPC 消息结构
# =========================

@dataclasses.dataclass
class RPCMessage(object):
    src: NodeID
    dst: NodeID
    type: RPCMessageType
    term: TERM
    payload: dict
    deliver_at: int


# =========================
# Node 实现
# =========================

class Node(NodeBase):

    def __init__(self, id: NodeID, current_term: TERM, state: NodeState,
                 voted_for: NodeID | None, election_deadline: int,
                 votes_received: set[NodeID], alive: bool):
        self.id = id
        self.current_term = current_term
        self.state = state
        self.voted_for = voted_for
        self.election_deadline = election_deadline
        self.votes_received = votes_received
        self.alive = alive

    # ---------------------------------------
    # 重置选举超时
    #
    # Raft 关键点：
    # 每一次重置 timeout 都必须随机
    # 否则 leader 挂掉后会集体超时
    # ---------------------------------------
    def _reset_election_timeout(self, cluster):
        self.election_deadline = cluster.now + random.randint(5, 60)

    # ---------------------------------------
    # term 单调性保证
    #
    # 如果收到更大的 term
    # 必须立刻退位为 follower
    # ---------------------------------------
    def _update_term_if_needed(self, incoming_term: TERM) -> bool:

        if incoming_term < self.current_term:
            return False

        if incoming_term > self.current_term:
            self.current_term = incoming_term
            self.state = NodeState.FOLLOWER
            self.voted_for = None

        return True

    # ---------------------------------------
    # 每个 tick 调用
    # ---------------------------------------
    def tick(self, now: int, cluster: "Cluster"):

        # 如果节点挂掉
        if not self.alive:
            # 如果是 leader 挂掉
            # 集群需要重新选举
            if self.state == NodeState.LEADER:
                self.state = NodeState.FOLLOWER
                cluster.leader_id = NodeID(-1)
            return

        # follower 和 candidate 需要检查是否超时
        if self.state in (NodeState.FOLLOWER, NodeState.CANDIDATE):
            if now >= self.election_deadline:
                print(f'Node {self.id} timeout at term {self.current_term}')
                self.start_election(cluster)

        # leader 需要周期性发送心跳
        if self.state == NodeState.LEADER:
            if now >= self.election_deadline:
                self.send_heartbeat(cluster)

    # ---------------------------------------
    # leader 发送心跳
    #
    # 心跳间隔较小
    # ---------------------------------------
    def send_heartbeat(self, cluster: "Cluster"):

        if not self.alive:
            return

        # leader 使用较短心跳间隔
        self.election_deadline = cluster.now + 3

        for node in cluster.nodes.values():
            if node.id == self.id:
                continue

            message = RPCMessage(
                self.id,
                node.id,
                RPCMessageType.AppendEntries,
                self.current_term,
                {},
                cluster.now
            )

            self._dispatch_message(message, cluster)

    # ---------------------------------------
    # 发起选举
    # ---------------------------------------
    def start_election(self, cluster: "Cluster"):

        self.state = NodeState.CANDIDATE

        # term 必须递增
        self.current_term = TERM(int(self.current_term) + 1)

        # 投自己一票
        self.voted_for = self.id
        self.votes_received = {self.id}

        # 重新随机选举超时
        self._reset_election_timeout(cluster)

        print(f'Node {self.id} starts election for term {self.current_term}')

        for node in cluster.nodes.values():

            if node.id == self.id:
                continue

            # 修复点：不能 break
            # 否则会提前结束循环
            if not node.alive:
                continue

            message = RPCMessage(
                self.id,
                node.id,
                RPCMessageType.RequestVote,
                self.current_term,
                {'candidate_id': self.id},
                cluster.now
            )

            self._dispatch_message(message, cluster)

    # ---------------------------------------
    # 消息入口
    # ---------------------------------------
    def on_message(self, message: RPCMessage, cluster: "Cluster"):

        if not self.alive:
            return

        if message.type == RPCMessageType.AppendEntries:
            self._handle_append_entries(message, cluster)

        elif message.type == RPCMessageType.RequestVote:
            self._handle_request_vote(message, cluster)

        elif message.type == RPCMessageType.AppendEntriesResp:
            self._handle_append_entries_response(message, cluster)

        elif message.type == RPCMessageType.RequestVoteResp:
            self._handle_request_vote_response(message, cluster)

    def _dispatch_message(self, message: RPCMessage, cluster: "Cluster"):
        cluster.send(message)

    # ---------------------------------------
    # 处理心跳
    # ---------------------------------------
    def _handle_append_entries(self, message, cluster):

        if not self._update_term_if_needed(message.term):
            # 旧 leader
            self._dispatch_message(
                RPCMessage(
                    self.id,
                    message.src,
                    RPCMessageType.AppendEntriesResp,
                    self.current_term,
                    {'success': False},
                    cluster.now
                ),
                cluster
            )
            return

        # 合法 leader
        self.state = NodeState.FOLLOWER

        # 关键点：随机重置 timeout
        self._reset_election_timeout(cluster)

        self._dispatch_message(
            RPCMessage(
                self.id,
                message.src,
                RPCMessageType.AppendEntriesResp,
                self.current_term,
                {'success': True},
                cluster.now
            ),
            cluster
        )

    # ---------------------------------------
    # 处理投票请求
    # ---------------------------------------
    def _handle_request_vote(self, message: RPCMessage, cluster: "Cluster"):

        if not self._update_term_if_needed(message.term):
            self._dispatch_message(
                RPCMessage(
                    self.id,
                    message.src,
                    RPCMessageType.RequestVoteResp,
                    self.current_term,
                    {'vote_granted': False},
                    cluster.now
                ),
                cluster
            )
            return

        if self.voted_for is None or self.voted_for == message.src:
            self.voted_for = message.src
            vote = True
        else:
            vote = False

        self._dispatch_message(
            RPCMessage(
                self.id,
                message.src,
                RPCMessageType.RequestVoteResp,
                self.current_term,
                {'vote_granted': vote},
                cluster.now
            ),
            cluster
        )

    # ---------------------------------------
    # 处理投票响应
    # ---------------------------------------
    def _handle_request_vote_response(self, message: RPCMessage, cluster: "Cluster"):

        if self.state != NodeState.CANDIDATE:
            return

        if not self._update_term_if_needed(message.term):
            return

        if not message.payload.get('vote_granted'):
            return

        self.votes_received.add(message.src)

        # 获得多数票
        if len(self.votes_received) > len(cluster.nodes) // 2:
            self.state = NodeState.LEADER
            cluster.leader_id = self.id
            print(f'Node {self.id} becomes leader for term {self.current_term}')

            # 立即宣告
            self.send_heartbeat(cluster)

    def _handle_append_entries_response(self, message: RPCMessage, cluster: "Cluster"):
        if not self._update_term_if_needed(message.term):
            return

    def __str__(self) -> str:
        return json.dumps(self.__dict__)


# =========================
# Cluster 模拟
# =========================

class Cluster:

    def __init__(self, nodes: list[Node]):
        self.nodes = {node.id: node for node in nodes}
        self.now = 0
        self.message_queue = []
        self.leader_id: NodeID = NodeID(-1)

        # 初始化随机超时
        for node in self.nodes.values():
            node._reset_election_timeout(self)

    def send(self, message: RPCMessage):
        self.message_queue.append(message)

    def deliver(self):
        for message in list(self.message_queue):
            if message.deliver_at <= self.now:
                self.nodes[message.dst].on_message(message, self)
                self.message_queue.remove(message)

    def tick(self):
        self.now += 1
        for node in self.nodes.values():
            node.tick(self.now, self)
        self.deliver()


# =========================
# 启动
# =========================

node1 = Node(NodeID(1), TERM(0), NodeState.FOLLOWER, None, 0, set(), True)
node2 = Node(NodeID(2), TERM(0), NodeState.FOLLOWER, None, 0, set(), True)
node3 = Node(NodeID(3), TERM(0), NodeState.FOLLOWER, None, 0, set(), True)


if __name__ == '__main__':

    cluster = Cluster([node1, node2, node3])

    for _ in range(1000):
        cluster.tick()
        print(
            f'tick: {cluster.now}, leader: {cluster.leader_id}\n'
            f'Node 1 term: {cluster.nodes[NodeID(1)].current_term}, state: {cluster.nodes[NodeID(1)].state}, alive: {cluster.nodes[NodeID(1)].alive}, deadline: {cluster.nodes[NodeID(1)].election_deadline}\n'
            f'Node 2 term: {cluster.nodes[NodeID(2)].current_term}, state: {cluster.nodes[NodeID(2)].state}, alive: {cluster.nodes[NodeID(2)].alive}, deadline: {cluster.nodes[NodeID(2)].election_deadline}\n'
            f'Node 3 term: {cluster.nodes[NodeID(3)].current_term}, state: {cluster.nodes[NodeID(3)].state}, alive: {cluster.nodes[NodeID(3)].alive}, deadline: {cluster.nodes[NodeID(3)].election_deadline}\n'
        )
        time.sleep(1)