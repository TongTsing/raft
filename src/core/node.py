from dataclasses import dataclass
from typing import NewType
from enum import Enum
import random
import time


# 定义节点状态
class NodeState(Enum):
    FOLLOWER = 2
    CANDIDATE = 1
    LEADER = 0


# 定义Node id
NodeID = NewType('NodeID', int)

# 定义term
TERM = NewType('TERM', int)


# RPCMessageType
class RPCMessageType(Enum):
    RequestVote = 0
    RequestVoteResponse = 1
    AppendEntries = 2
    AppendEntriesResponse = 3


# 定义RPC Message
@dataclass
class RPCMessage:
    src: NodeID
    dst: NodeID
    type: RPCMessageType
    term: TERM
    payload: dict
    deliver_at: int


@dataclass
class Node:
    id: NodeID
    current_term: TERM
    state: NodeState
    voted_for: NodeID | None
    election_deadline: int
    votes_received: set[NodeID]
    alive: bool
    heartbeat_deadline: int | None
    leader_id: NodeID | None

    def __init__(self, id: NodeID, current_term: TERM, state: NodeState, voted_for: NodeID | None, election_deadline: int, votes_received: set[NodeID], alive: bool):
        self.id = id
        self.current_term = current_term
        self.state = state
        self.voted_for = voted_for
        self.election_deadline = election_deadline
        self.votes_received = votes_received
        self.alive = alive
        self.heartbeat_deadline: None|int = None
        self.leader_id = None

    def tick(self, now: int, cluster: "Cluster"):
        # 检查节点是否死掉
        if not self.alive:
            return

        # follower 或 candidate 需要检查 election_timeout
        if self.state == NodeState.FOLLOWER or self.state == NodeState.CANDIDATE:
            if now >= self.election_deadline:
                self.start_election(cluster)

        # leader 需要定期发送心跳
        if self.state == NodeState.LEADER:
            if self.heartbeat_deadline is None:
                return
            if now >= self.heartbeat_deadline:
                self.send_heartbeat(cluster)

    def on_message(self, message: RPCMessage, cluster: "Cluster"):
        if not self.alive:
            return

        # 分发消息类型
        if message.type == RPCMessageType.RequestVote:
            self._handle_request_vote(message, cluster)
        elif message.type == RPCMessageType.RequestVoteResponse:
            self._handle_request_vote_response(message, cluster)
        elif message.type == RPCMessageType.AppendEntries:
            self._handle_append_entries(message, cluster)
        elif message.type == RPCMessageType.AppendEntriesResponse:
            self._handle_append_entries_response(message, cluster)

    def _dispatch_message(self, message: RPCMessage, cluster: "Cluster"):
        cluster.send(message)

    def _handle_request_vote(self, message: RPCMessage, cluster: "Cluster"):
        # 投票逻辑：拒绝过期请求，允许自己还没投过票的投票
        if message.term < self.current_term:
            # 返回失败
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResponse, self.current_term, {'vote_granted': False}, 0)
            self._dispatch_message(response, cluster)
            return

        if message.term > self.current_term:
            self.state = NodeState.FOLLOWER
            self.voted_for = None
            self.current_term = message.term
            self.election_deadline = random.randint(10, 20) + int(time.time())
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResponse, self.current_term, {'vote_granted': False}, 0)
            self._dispatch_message(response, cluster)
            return

        if self.voted_for is None or self.voted_for == message.src:
            self.voted_for = message.src
            self.current_term = message.term
            # 发送投票响应
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResponse, self.current_term, {'vote_granted': True}, 0)
            self._dispatch_message(response, cluster)
        else:
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResponse, self.current_term, {'vote_granted': False}, 0)
            self._dispatch_message(response, cluster)

    def _handle_request_vote_response(self, message: RPCMessage, cluster: "Cluster"):
        # 如果自己是 candidate，且收到了投票
        if self.state == NodeState.CANDIDATE and message.term == self.current_term:
            if message.payload['vote_granted']:
                self.votes_received.add(message.src)

            # 如果获得了多数票，成为 leader
            if len(self.votes_received) > len(cluster.nodes) // 2:
                self.state = NodeState.LEADER
                self.leader_id = self.id
                # 更新cluster中的leader
                cluster.leader_id = self.id
                print(f"Node {self.id} is now the leader for term {self.current_term}")

    def _handle_append_entries(self, message: RPCMessage, cluster: "Cluster"):
        # 心跳响应，重置 election deadline
        if message.term >= self.current_term:
            self.state = NodeState.FOLLOWER
            self.voted_for = None
            self.current_term = message.term
            self.election_deadline = random.randint(150, 300) + int(time.time())
            response = RPCMessage(self.id, message.src, RPCMessageType.AppendEntriesResponse, self.current_term, {}, 0)
            self._dispatch_message(response, cluster)

    def _handle_append_entries_response(self, message: RPCMessage, cluster: "Cluster"):
        pass

    def start_election(self, cluster: "Cluster"):
        self.state = NodeState.CANDIDATE
        self.current_term = TERM(int(self.current_term) + 1)
        self.voted_for = self.id
        self.votes_received = {self.id}
        self.election_deadline = random.randint(150, 300) + int(time.time())
        print(f"Node {self.id} is starting election for term {self.current_term}")
        
        for node in cluster.nodes.values():
            if node.id != self.id:
                message = RPCMessage(self.id, node.id, RPCMessageType.RequestVote, self.current_term, {'candidate_id': self.id}, 0)
                self._dispatch_message(message, cluster)

    def send_heartbeat(self, cluster: "Cluster"):
        self.heartbeat_deadline = int(time.time()) + 5
        for node in cluster.nodes.values():
            if node.id != self.id:
                message = RPCMessage(self.id, node.id, RPCMessageType.AppendEntries, self.current_term, {}, 0)
                self._dispatch_message(message, cluster)


class Cluster:
    def __init__(self, nodes: list):
        self.nodes = {node.id: node for node in nodes}
        self.now = int(time.time())
        self.message_queue = []
        self.leader_id: NodeID | None = None

    def send(self, message: RPCMessage):
        self.message_queue.append(message)

    def deliver(self):
        for message in self.message_queue:
            if message.deliver_at <= self.now:
                self.nodes[message.dst].on_message(message, self)
        self.message_queue = [msg for msg in self.message_queue if msg.deliver_at > self.now]

    def tick(self):
        self.now += 1
        for node in self.nodes.values():
            node.tick(self.now, self)
        self.deliver()


# 初始化集群和节点
node1 = Node(id=NodeID(1), current_term=TERM(0), state=NodeState.FOLLOWER, voted_for=None, election_deadline=int(time.time()) + random.randint(150, 300), votes_received=set(), alive=True)
node2 = Node(id=NodeID(2), current_term=TERM(0), state=NodeState.FOLLOWER, voted_for=None, election_deadline=int(time.time()) + random.randint(150, 300), votes_received=set(), alive=True)
node3 = Node(id=NodeID(3), current_term=TERM(0), state=NodeState.FOLLOWER, voted_for=None, election_deadline=int(time.time()) + random.randint(150, 300), votes_received=set(), alive=True)

cluster = Cluster([node1, node2, node3])

# 模拟集群进行 100 个 tick
for _ in range(100):
    cluster.tick()
    print(f'tick {cluster.now, cluster.nodes}')
    time.sleep(1)  # 模拟 1 秒钟的时间进程