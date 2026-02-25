from dataclasses import dataclass
import json
import os
import random
import signal
import time
from typing import NewType
from enum import Enum

# 节点id
NodeID = NewType('NodeID', int)

# TERM
TERM = NewType('TERM', int)

# 节点状态
class NodeState(Enum):
    FOLLOWER = 2
    CANDIDATE = 1
    LEADER = 0

# RPC消息类型
class RPCMessageType(Enum):
    RequestVote = 'RequestVote'
    RequestVoteResp = 'RequestVoteResp'
    AppendEntries = 'AppendEntries'
    AppendEntriesResp = 'AppendEntriesResp'

# 定义Node状态机
@dataclass
class NodeBase(object):
    id: NodeID # node id
    state: NodeState # 节点状态
    current_term: TERM # 当前 term
    voted_for: NodeID | None # 被选为候选人的节点 id
    election_deadline: int # 选举超时时间 (随机生成)
    votes_received: set[NodeID] # candidate 收到的票数
    alive: bool


# 定义节点通信的Message
@dataclass
class RPCMessage(object):
    src: NodeID # 源节点id
    dst: NodeID # 目标节点id
    type: RPCMessageType # 消息类型 RequestVote / RequestVoteResp / AppendEntries（心跳先留接口）
    term: TERM # term
    payload: dict # 消息载荷
    deliver_at: int # 消息到达时间(模拟延时)


# 实现一个base node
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
    
    def tick(self, now: int, cluster: "Cluster"):
        '''
            tick接口用于检查节点状态, node要确认自己有没有需要做的事情, 发起选举/心跳
        '''
        
        # 判断是否死掉
        if not self.alive:
            return 
        
        # Candidate和follower要检查选举超时
        if self.state == NodeState.FOLLOWER or self.state == NodeState.CANDIDATE:
            if now >= self.election_deadline:
                self.start_election(cluster)

        # leader简单发送心跳
        if self.state == NodeState.LEADER:
            if now >= self.election_deadline:
                self.send_heartbeat(cluster)
            
    # 发送心跳
    def send_heartbeat(self, cluster: "Cluster"):
        # 更新心跳时间
        self.election_deadline = int(time.time()) + 5
        # 给Node发送心跳
        for node in cluster.nodes.values():
            if node.id != self.id:
                message = RPCMessage(self.id, node.id, RPCMessageType.AppendEntries, self.current_term, {}, 0)
                self._dispatch_message(message, cluster)                

    # 开始选举
    def start_election(self, cluster: "Cluster"):
        self.state = NodeState.CANDIDATE
        self.current_term = TERM(int(self.current_term) + 1)
        self.voted_for = self.id
        self.votes_received = {self.id}
        self.election_deadline = random.randint(1, 20) + int(time.time())
        print(f"Node {self.id} is starting election for term {self.current_term}")
        
        for node in cluster.nodes.values():
            if node.id != self.id:
                message = RPCMessage(self.id, node.id, RPCMessageType.RequestVote, self.current_term, {'candidate_id': self.id}, 0)
                self._dispatch_message(message, cluster)

    # 处理RPC消息
    def on_message(self, message: RPCMessage, cluster: "Cluster"):
        # 判断节点存活
        if not self.alive:
            return
    
        # 分发消息
        if message.type == RPCMessageType.AppendEntries:
            '''
                AppendEntries消息处理
            '''
            self._handle_append_entries(message, cluster)

        if message.type == RPCMessageType.RequestVote:
            '''
                RequestVote消息处理
            '''
            self._handle_request_vote(message, cluster)
        
        if message.type == RPCMessageType.AppendEntriesResp:
            '''
                AppendEntriesResponse消息处理
            '''
            self._handle_append_entries_response(message, cluster)

        if message.type == RPCMessageType.RequestVoteResp:
            '''
                RequestVoteResponse消息处理
            '''
            self._handle_request_vote_response(message, cluster)
        
    def _dispatch_message(self, message: RPCMessage, cluster: "Cluster"):
        cluster.send(message)

    def _handle_append_entries(self, message: RPCMessage, cluster: "Cluster"):
        # 心跳消息处理，不处理过期心跳。
        if message.term >= self.current_term:
            self.state = NodeState.FOLLOWER
            self.voted_for = None
            self.current_term = message.term
            self.election_deadline = random.randint(1, 20) + int(time.time())
            response = RPCMessage(self.id, message.src, RPCMessageType.AppendEntriesResp, self.current_term, {}, 0)
            self._dispatch_message(response, cluster)

    def _handle_request_vote(self, message: RPCMessage, cluster: "Cluster"):
        # 如果接收到的请求的 term 小于当前节点的 term，拒绝投票
        if self.current_term > message.term:
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResp, self.current_term, {'vote_granted': False}, 0)
            self._dispatch_message(response, cluster)
            return
        
        # 如果收到的请求的 term 大于当前节点的 term
        if self.current_term < message.term:
            # 更新 term，变为 follower
            self.current_term = message.term
            self.state = NodeState.FOLLOWER
            self.voted_for = None  # 清空投票记录
            self.election_deadline = random.randint(1, 20) + int(time.time())  # 更新选举超时
            # 向 candidate 发送拒绝投票的消息
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResp, self.current_term, {'vote_granted': False}, 0)
            self._dispatch_message(response, cluster)
            return

        # 如果节点还没有投票，或者已经投给了请求的节点
        if self.voted_for is None or self.voted_for == message.src:
            self.voted_for = message.src
            # 如果请求的 term 和当前节点的 term 相同，则同意投票
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResp, self.current_term, {'vote_granted': True}, 0)
            self._dispatch_message(response, cluster)
        else:
            # 拒绝投票
            response = RPCMessage(self.id, message.src, RPCMessageType.RequestVoteResp, self.current_term, {'vote_granted': False}, 0)
            self._dispatch_message(response, cluster)

    def _handle_append_entries_response(self, message: RPCMessage, cluster: "Cluster"):
        pass

    def _handle_request_vote_response(self, message: RPCMessage, cluster: "Cluster"):
        # 判断是否是自己的响应
        if self.current_term == message.dst and self.state == NodeState.CANDIDATE:
            self.votes_received.add(message.src)

            if len(self.votes_received) > len(cluster.nodes.values()) // 2:
                self.state = NodeState.LEADER
                cluster.leader_id = self.id
                print(f"Node {self.id} is now the leader for term {self.current_term}")
            
    def __str__(self) -> str:
        return json.dumps(self.__dict__)
    

# 集群模拟
class Cluster:
    def __init__(self, nodes: list[Node]):
        self.nodes = {node.id: node for node in nodes}
        self.now = int(time.time())
        self.message_queue = []
        self.leader_id: NodeID = NodeID(-1)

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
node1 = Node(
        id=NodeID(1), 
        current_term=TERM(0), 
        state=NodeState.FOLLOWER, 
        voted_for=None, 
        election_deadline=int(time.time()) + random.randint(1, 20), 
        votes_received=set(), alive=True
    )
node2 = Node(
        id=NodeID(2), 
        current_term=TERM(0), 
        state=NodeState.FOLLOWER, 
        voted_for=None, 
        election_deadline=int(time.time()) + random.randint(1, 20), 
        votes_received=set(), alive=True
    )
node3 = Node(
        id=NodeID(3), 
        current_term=TERM(0), 
        state=NodeState.FOLLOWER, 
        voted_for=None, 
        election_deadline=int(time.time()) + random.randint(1, 20), 
        votes_received=set(), alive=True
    )


def SIGINT_Handler(signum, frame):
    global cluster
    print(f"Received signal {signum}")
    if cluster.leader_id is  None:
        print(f'cluster leader is None')
    cluster.nodes[cluster.leader_id].alive = False 
    print(f'node {cluster.leader_id} is offline')


# 用于恢复集群
def SIGRTMIN_Handler(signum, frame):
    global cluster
    for node in cluster.nodes.values():
        if node.alive == False:
            node.alive = True


if __name__ == '__main__':
    print(os.getpid())
    # 配置信号处理
    signal.signal(signal.SIGINT, SIGINT_Handler)
    signal.signal(signal.SIGRTMIN, SIGRTMIN_Handler)
    cluster = Cluster([node1, node2, node3])

    # 模拟集群进行 100 个 tick
    for _ in range(1000):
        cluster.tick()
        print(f'tick: {cluster.now}, leader: {cluster.leader_id}, cluster_nodes: {json.dumps([f"term:{node.current_term} {str(node.id)} {str(node.alive)} {node.state} {node.election_deadline}" for node in cluster.nodes.values()], indent=2)} ')
        time.sleep(1)  # 模拟 1 秒钟的时间进程
        
        # 手动触发leader下线
