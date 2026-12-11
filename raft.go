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

// 角色转字符串，方便打印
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
	Term        int
	CandidateID int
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
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
}

// AppendEntriesReply 追加日志的回复（接收方 Follower -> 发送方 Leader）
type AppendEntriesReply struct {
	// 接收方当前的任期号。
	// Leader 收到回复后：如果发现 Follower 的 Term 比自己的大，
	// 说明自己是个旧时代的残党，必须马上退位变成 Follower。
	Term    int
	Success bool //一致性检查是否通过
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
	mu          sync.Mutex    // 并发安全
	VoteDDL     time.Time     // 选举截止时间
	net         *Network      // 用来发送 RPC
	peers       []int         // 其他节点 ID，不含自己
	stopCh      chan struct{} // 关闭时通知后台 goroutine 退出
	stopOnce    sync.Once
	Log         []LogEntry //下标0为占位条目, 真实日志从1开始
}

// NodeState 是某一时刻节点状态的只读快照。
// 它不带锁，可以安全地跨协程传递、打印、写日志，
// 从根上避免“持锁打印 -> String 再次加锁”的自死锁。
type NodeState struct {
	ID          int
	CurrentTerm int
	Role        NodeRole
	VotedFor    int
}

// String 返回便于阅读的状态描述。
func (s NodeState) String() string {
	return fmt.Sprintf("[Node %d] Term: %d | Role: %s | VotedFor: %d",
		s.ID, s.CurrentTerm, s.Role, s.VotedFor)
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
	}
}

// NewNode 创建一个处于 Follower 状态的节点；peers 不包含自己。
func NewNode(id int, peers []int, net *Network) *Node {
	return &Node{
		ID:          id,
		CurrentTerm: 1,
		Role:        Follower,
		VotedFor:    -1,
		net:         net,
		peers:       peers,
		stopCh:      make(chan struct{}),
		Log:         []LogEntry{{Term: 0}},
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
