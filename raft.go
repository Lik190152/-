package main

import (
	"fmt"
	"sync"
	"time"
)

// ==========================================
// 1. 定义节点角色
// ==========================================

// NodeRole 表示节点在 Raft 中的角色。
type NodeRole int

const (
	Follower NodeRole = iota
	Candidate
	Leader
)

// String 返回角色的可读名称。
func (r NodeRole) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// ==========================================
// 2. 定义两种 RPC 的请求和回复结构体
// ==========================================

// RequestVoteArgs 请求投票的参数（发送方 -> 接收方）
type RequestVoteArgs struct {
	// 候选人的当前任期号。
	// 接收方会根据这个 Term 判断：如果比我的大，
	// 我就更新自己的 Term 并变成 Follower；如果比我的小，我直接拒绝。
	Term         int
	CandidateID  int
	LastLogIndex int // 候选人最后一条日志的下标
	LastLogTerm  int // 候选人最后一条日志的任期
}

// RequestVoteReply 请求投票的回复（接收方 -> 发送方）
type RequestVoteReply struct {
	// 接收方当前的任期号。
	// 候选人收到回复后，会对比：如果对方的 Term 比我大，
	// 说明我落伍了，我得更新自己的 Term 并退回 Follower。
	Term        int
	VoteGranted bool // 是否把票投给了这个候选人
}

// AppendEntriesArgs 追加日志的参数（发送方 Leader -> 接收方 Follower）
type AppendEntriesArgs struct {
	// 领导人的当前任期号。
	// 接收方检查：如果 Leader 的 Term 还没我大，
	// 那说明是个过期的 Leader，直接拒绝。
	Term         int
	LeaderID     int // Leader 的节点 ID，方便 Follower 重定向客户端
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply 追加日志的回复（接收方 Follower -> 发送方 Leader）
type AppendEntriesReply struct {
	// 接收方当前的任期号。
	// Leader 收到回复后：如果发现 Follower 的 Term 比自己的大，
	// 说明自己是个旧时代的残党，必须马上退位变成 Follower。
	Term          int
	Success       bool // 一致性检查是否通过
	ConflictTerm  int  // 快速回退：冲突位置的任期（-1 表示 Follower 日志过短）
	ConflictIndex int  // 快速回退：冲突任期的首条下标，或 Follower 日志长度
}

// ==========================================
// 3. 定义节点结构体与状态快照
// ==========================================

// Node 的状态字段由 mu 保护。
// 约定：持有 mu 时不要打印节点、不要发 RPC；
// 需要日志就先取 Snapshot()，在锁外格式化。
type Node struct {
	ID          int
	CurrentTerm int
	Role        NodeRole      // 当前角色
	VotedFor    int           // 给谁投了票, -1 表示没投
	LeaderID    int           // 当前已知的 Leader ID, -1 表示未知
	persister   Persister     // 持久化存储（CurrentTerm / VotedFor / Log）
	mu          sync.Mutex    // 并发安全
	VoteDDL     time.Time     // 选举截止时间
	net         *Network      // 用来发送 RPC
	peers       []int         // 其他节点 ID，不含自己
	stopCh      chan struct{} // 关闭时通知后台 goroutine 退出
	stopOnce    sync.Once
	Log         []LogEntry    // 下标 0 为占位条目，真实日志从 1 开始
	NextIndex   map[int]int   // 下一次要发给某个 peer 的起始下标
	MatchIndex  map[int]int   // 已经确认和某个 peer 一致的最大下标
	CommitIndex int           // 已知已提交的最大下标
	LastApplied int           // 已经交给状态机执行到的下标
	ApplyCh     chan ApplyMsg // 已提交的日志通过它交给状态机
	applyNotify chan struct{} // 提交推进时唤醒 applier（容量 1，避免轮询）
}

// NodeState 是某一时刻节点状态的只读快照。
// 它不带锁，可以安全地跨协程传递、打印、写日志，
// 从根上避免“持锁打印 -> String 再次加锁”的自死锁。
type NodeState struct {
	ID          int
	CurrentTerm int
	Role        NodeRole
	VotedFor    int
	LeaderID    int
	CommitIndex int
	LastApplied int
}

// String 返回便于阅读的状态描述。
func (s NodeState) String() string {
	return fmt.Sprintf("[Node %d] Term: %d | Role: %s | VotedFor: %d | LeaderID: %d",
		s.ID, s.CurrentTerm, s.Role, s.VotedFor, s.LeaderID)
}

// Snapshot 在锁内取出当前状态，返回后不再持有锁。
func (n *Node) Snapshot() NodeState {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stateLocked()
}

// Status 返回当前任期和是否 Leader。
func (n *Node) Status() (term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.CurrentTerm, n.Role == Leader
}

// stateLocked 组装快照，调用方必须已持有 n.mu。
func (n *Node) stateLocked() NodeState {
	return NodeState{
		ID:          n.ID,
		CurrentTerm: n.CurrentTerm,
		Role:        n.Role,
		VotedFor:    n.VotedFor,
		LeaderID:    n.LeaderID,
		CommitIndex: n.CommitIndex,
		LastApplied: n.LastApplied,
	}
}

// NewNode 创建一个带默认内存持久化器的 Follower 节点；peers 不包含自己。
func NewNode(id int, peers []int, net *Network) *Node {
	return NewNodeWithPersister(id, peers, net, NewMemoryPersister())
}

// NewNodeWithPersister 创建一个接入指定 Persister 的 Follower 节点；
// 若 persister 中已有历史状态，会自动恢复 CurrentTerm、VotedFor 和 Log。
func NewNodeWithPersister(id int, peers []int, net *Network, p Persister) *Node {
	n := &Node{
		ID:          id,
		CurrentTerm: 0,
		Role:        Follower,
		VotedFor:    -1,
		LeaderID:    -1,
		persister:   p,
		net:         net,
		peers:       peers,
		stopCh:      make(chan struct{}),
		Log:         []LogEntry{{Term: 0}},
		NextIndex:   make(map[int]int),
		MatchIndex:  make(map[int]int),
		ApplyCh:     make(chan ApplyMsg, 256),
		applyNotify: make(chan struct{}, 1),
	}
	n.readPersistLocked()
	go n.applier()
	return n
}

// notifyApply 非阻塞地唤醒 applier 协程。
func (n *Node) notifyApply() {
	if n.applyNotify == nil {
		return
	}
	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
}

// Stop 停止节点的后台 goroutine（幂等，可安全重复调用）。
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		if n.stopCh != nil {
			close(n.stopCh)
		}
	})
}
