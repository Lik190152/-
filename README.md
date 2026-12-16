# ezraft：Raft 共识算法原理与 Go 实现速查手册

> 一份**原理图解 + 完整 Go 实现**一一对应的 Raft 速查手册。
> 所有代码片段均取自本仓库实际运行并通过全部 46 项测试的源码，可直接对照阅读、快速复习或二次扩展。

---

## 目录

- [快速运行与文件地图](#快速运行与文件地图)
- [1. Raft 核心心智模型](#1-raft-核心心智模型)
- [2. 核心数据结构与模拟网络](#2-核心数据结构与模拟网络)
- [3. 领导者选举与心跳](#3-领导者选举与心跳)
- [4. 日志复制、冲突修复与快速回退](#4-日志复制冲突修复与快速回退)
- [5. 提交推进与事件驱动应用](#5-提交推进与事件驱动应用)
- [6. 安全性图解：为什么两条规则缺一不可](#6-安全性图解为什么两条规则缺一不可)
- [7. Go 并发设计与防坑速查](#7-go-并发设计与防坑速查)
- [8. 测试矩阵与常用命令](#8-测试矩阵与常用命令)
- [附录：Raft Figure 2 中文规则速查卡](#附录raft-figure-2-中文规则速查卡)

---

## 快速运行与文件地图

```bash
# 运行 3 节点演示（选主 → 写入 3 条命令 → 全部节点按序应用）
go run .

# 运行全量 46 项单元测试、崩溃重启测试与故障场景测试
go test -v -count=1 ./...

# 高强度多轮压测（检验并发、崩溃重启与随机时序稳定性）
go test -count=5 -run "TestScenario|Test.*Crash|Test.*Restart" ./...
```

| 文件 | 职责 | 核心函数 / 类型 |
|---|---|---|
| `raft.go` | 角色、RPC 结构体（含 `LeaderID`）、节点状态与生命周期 | `NodeRole`、`RequestVote*`、`AppendEntries*`、`Node`、`NodeState`、`Snapshot`、`Status`、`NewNode`、`NewNodeWithPersister`、`Stop` |
| `persist.go` | 持久态抽象（`CurrentTerm`/`VotedFor`/`Log` 落盘与重启恢复） | `Persister`、`MemoryPersister`、`FilePersister`、`persistLocked`、`readPersistLocked` |
| `election.go` | 超时巡检、并发拉票、投票规则、单节点选主、心跳循环 | `ticker`、`tick`、`startElection`、`HandleRequestVote`、`becomeLeaderLocked`、`stepDownLocked`、`startHeartbeat` |
| `replication.go` | 客户端写入、一致性检查、冲突截断、快速回退与立即重试 | `LogEntry`、`Start`、`HandleAppendEntries`、`sendAppendEntries`、`sendAppendEntriesToPeer` |
| `commit.go` | 多数派提交推进与事件驱动状态机应用 | `ApplyMsg`、`advanceCommitLocked`、`applier`、`applyCommitted` |
| `network.go` | 进程内模拟网络（断网、分区、丢包、随机延迟） | `Network`、`SetNodeOnline`、`SetGroup`、`SetFaults`、`SendRequestVote`、`SendAppendEntries` |
| `main.go` | 3 节点端到端运行入口 | `main` |
| `*_test.go` | 单元测试、崩溃重启测试与第 10 课故障剧本（共 46 个测试） | `raft_test.go`、`election_test.go`、`replication_test.go`、`commit_test.go`、`persist_test.go`、`scenario_test.go` |
| `docs/` | 论文原文 PDF、复习错题本与配图 | `In Search of an Understandable Consensus Algorithm.pdf`、`review_notes.md`、`images/raft-figure8.png` |

---

## 1. Raft 核心心智模型

### 1.1 复制状态机（Replicated State Machine）

> **只要多台机器从相同的初始状态出发，按完全相同的顺序执行相同的命令，最终状态必然完全一致。**

```mermaid
flowchart LR
    C["客户端命令 Start(cmd)"] --> R["Raft 共识层"]
    R --> L["各节点一致的日志 Log"]
    L --> A["ApplyCh 按序输出"]
    A --> SM["业务状态机 (如 KV map)"]
```

**边界划分**：Raft 只保证所有节点按相同顺序拿到同一份日志，不解释命令内容；执行命令是上层状态机的事。

### 1.2 多数派（Quorum）与“必重叠”定理

集群共 N 台节点，多数派为 `N/2 + 1`（整除，即超过半数）：

| 集群规模 N | 多数派 | 最多容忍宕机 | 说明 |
|:---:|:---:|:---:|---|
| 3 | 2 | 1 | 最小容错集群 |
| 5 | 3 | 2 | 生产最常见配置 |
| 4 | 3 | 1 | 容错与 3 台相同但开销更大，不推荐偶数台 |

> **核心推论：任意两个多数派至少有 1 台重叠节点。**
> 无论是“同一任期最多一个 Leader”还是“新 Leader 必然包含所有已提交日志”，底层全靠这条鸽巢原理保证。

### 1.3 任期（Term）与全算法铁律

分布式系统没有可靠的全局物理时钟，Raft 用单调递增的整数 **任期（Term）** 作为逻辑时钟（可类比“朝代编号”）：
- 每次发起选举，任期 +1；每个任期**最多选出 1 个 Leader**（也可能平票无 Leader）。
- **每条 RPC 请求和回复都携带 `Term`**，所有节点在收到任何 RPC 请求或回复时，第一件事都是执行**任期铁律**：
  1. **对方任期 > 我**：立刻更新 `CurrentTerm`、退回 `Follower`、清空 `VotedFor = -1`。
  2. **对方任期 < 我**：视为过时消息，直接拒绝并在回复中带上自己的 `CurrentTerm`（通知对方退位）。

### 1.4 三种角色转换图

```mermaid
stateDiagram-v2
    [*] --> Follower : 节点启动
    Follower --> Candidate : 选举超时 (Term+1, 投给自己)
    Candidate --> Candidate : 选举超时未分胜负 (开启新一轮)
    Candidate --> Leader : 获得超过半数选票 (立刻发心跳)
    Candidate --> Follower : 收到合法 Leader 心跳或更大任期
    Leader --> Follower : 发现更大任期 (退位并重置计时器)
```

---

## 2. 核心数据结构与模拟网络

### 2.1 `Node` 结构体全景（`raft.go`）

`Node` 所有可变状态均由同一把互斥锁 `mu` 保护。字段按职责分为 5 组：

```go
type Node struct {
	// 1) 身份与网络
	ID    int
	net   *Network // 用来发送 RPC
	peers []int    // 其他节点 ID，不含自己

	// 2) 选举状态（对应论文 Persistent + Volatile 状态）
	CurrentTerm int
	Role        NodeRole  // Follower / Candidate / Leader
	VotedFor    int       // 当前任期投给了谁，-1 表示尚未投票
	VoteDDL     time.Time // 下一次选举超时的截止时刻

	// 3) 日志与复制进度（下标 0 为哨兵，真实日志从 1 开始）
	Log        []LogEntry  // 日志条目数组
	NextIndex  map[int]int // Leader 专用：下一次发给 peer 的起始下标
	MatchIndex map[int]int // Leader 专用：已确认与 peer 一致的最大下标

	// 4) 提交与应用水位线（永远满足 LastApplied <= CommitIndex）
	CommitIndex int           // 已知已提交的最大下标
	LastApplied int           // 已投递到 ApplyCh 的最大下标
	ApplyCh     chan ApplyMsg // 向上层状态机输出已提交日志
	applyNotify chan struct{} // 容量为 1 的信号通道，用于唤醒 applier

	// 5) 并发与生命周期
	mu       sync.Mutex    // 保护上述所有可变状态
	stopCh   chan struct{} // close 时广播所有后台协程退出
	stopOnce sync.Once     // 保证 Stop() 幂等，不会重复 close panic
}
```

#### 只读快照模式：从根上杜绝“持锁打印自死锁”

如果在 `Node` 上直接实现 `String()` 并在其中加锁，一旦有人在持有 `n.mu` 时写 `fmt.Println(n)`，就会发生同协程二次加锁导致自死锁。本项目的解法是引入**无锁的值类型快照 `NodeState`**：

```go
type NodeState struct {
	ID          int
	CurrentTerm int
	Role        NodeRole
	VotedFor    int
	CommitIndex int
	LastApplied int
}

// Snapshot 在锁内取出当前状态，返回后不再持有锁，可安全跨协程传递和打印。
func (n *Node) Snapshot() NodeState {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stateLocked()
}
```

### 2.2 两种 RPC 结构体（`raft.go`）

Raft 整个共识协议只需要两种 RPC（心跳就是 `Entries` 为空的 `AppendEntries`）：

```go
// 1. 拉票 RPC（Candidate -> 所有节点）
type RequestVoteArgs struct {
	Term         int // 候选人当前任期
	CandidateID  int // 候选人编号
	LastLogIndex int // 候选人最后一条日志的下标（安全规则一：选举限制）
	LastLogTerm  int // 候选人最后一条日志的任期（安全规则一：选举限制）
}

type RequestVoteReply struct {
	Term        int  // 接收方当前任期（用于让过期候选人退位）
	VoteGranted bool // 是否同意投票
}

// 2. 心跳 / 日志复制 RPC（Leader -> Follower）
type AppendEntriesArgs struct {
	Term         int        // Leader 当前任期
	PrevLogIndex int        // 新日志紧挨着的前一条日志下标（一致性检查）
	PrevLogTerm  int        // PrevLogIndex 处日志的任期（一致性检查）
	Entries      []LogEntry // 要追加的日志条目；为空时表示纯心跳
	LeaderCommit int        // Leader 当前已知的 CommitIndex（累积提交）
}

type AppendEntriesReply struct {
	Term          int  // 接收方当前任期（用于让过期 Leader 退位）
	Success       bool // 一致性检查是否通过
	ConflictTerm  int  // 快速回退：冲突位置的任期（-1 表示 Follower 日志过短）
	ConflictIndex int  // 快速回退：冲突任期的首条下标，或 Follower 当前日志长度
}
```

### 2.3 模拟网络（`network.go`）

**关键设计原则**：断网、分区、丢包、延迟全部是**网络层的事实**，节点对象自身不知道自己是否断网。

```go
type Network struct {
	mu       sync.RWMutex
	nodes    map[int]*Node
	offline  map[int]bool  // 节点宕机/拔网线开关
	group    map[int]int   // 网络分区编号：仅同组节点互通（默认全在 0 组）
	dropRate float64       // 丢包率 [0, 1]
	minDelay time.Duration // 最小模拟延迟（默认 1ms）
	maxDelay time.Duration // 最大模拟延迟（默认 10ms）
}
```

投递时**绝不持网络锁去调用接收方的处理函数**，防止死锁；同时在随机延迟前后做两次可达性检查，模拟“发包途中拔网线”：

```go
func (net *Network) deliver(from, to int) error {
	if err := net.checkReachable(from, to); err != nil {
		return err
	}

	net.mu.RLock()
	minDelay, maxDelay, dropRate := net.minDelay, net.maxDelay, net.dropRate
	net.mu.RUnlock()

	delay := minDelay
	if maxDelay > minDelay {
		delay += time.Duration(rand.Int63n(int64(maxDelay - minDelay)))
	}
	time.Sleep(delay)

	if dropRate > 0 && rand.Float64() < dropRate {
		return fmt.Errorf("packet dropped: %d -> %d", from, to)
	}
	return net.checkReachable(from, to)
}

func (net *Network) SendRequestVote(from, to int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	if err := net.deliver(from, to); err != nil {
		return nil, err
	}
	net.mu.RLock()
	receiver := net.nodes[to]
	net.mu.RUnlock()
	return receiver.HandleRequestVote(args), nil // 释放网络锁后，再进入接收方节点锁
}
```

---

## 3. 领导者选举与心跳

### 3.1 时间参数设计的两条原则（`election.go`）

```go
const (
	electionTimeoutMin = 300 * time.Millisecond // 选举超时下限
	electionTimeoutMax = 600 * time.Millisecond // 选举超时上限
	tickInterval       = 10 * time.Millisecond  // 巡检周期，远小于选举超时
	heartbeatInterval  = 100 * time.Millisecond // 心跳间隔，远小于选举超时
)
```

1. **心跳间隔远小于选举超时**（100ms vs 300~600ms）：容忍偶发网络抖动或单次丢包，避免健康 Leader 被误判宕机。
2. **选举超时必须随机化**（每次重置都在 `[300ms, 600ms)` 随机取值）：防止多节点同时超时瓜分选票陷入无限重选的**活锁**。

### 3.2 为什么用 `VoteDDL` 截止时间 + `NewTicker` 而不是 `time.Timer`？

直接重置 `time.Timer` 在 Go 中存在排空 channel 的并发陷阱；记录一个截止时间点 `VoteDDL` 再用 10ms 周期巡检，重置只需一行 `n.VoteDDL = time.Now().Add(...)`，逻辑极简且无竞态：

```go
// tick 检查是否超时；超时则原子完成发起选举的 4 件事，返回锁外可用的快照。
func (n *Node) tick() (NodeState, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Leader 不需要选举超时；未到截止时间则跳过
	if n.Role == Leader || time.Now().Before(n.VoteDDL) {
		return NodeState{}, false
	}

	// 发起选举必须同步完成的 4 件事
	n.Role = Candidate
	n.CurrentTerm += 1
	n.VotedFor = n.ID
	n.resetTimeLocked() // 防止本轮平票卡死，到时可开启下一轮

	return n.stateLocked(), true
}

// ticker 常驻后台：每 10ms 醒来巡检一次，收到 stopCh 关闭信号立即退出。
func (n *Node) ticker() {
	n.ResetTimer()
	t := time.NewTicker(tickInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
			if st, started := n.tick(); started {
				fmt.Printf("节点 %d 在任期 %d 发起选举\n", st.ID, st.CurrentTerm)
				go n.startElection(st.CurrentTerm) // 异步拉票，不阻塞巡检
			}
		}
	}
}
```

### 3.3 统一退位与当选初始化（`election.go`）

把“发现更大任期退回 Follower”收敛为一个辅助函数，杜绝多处复制粘贴时漏清 `VotedFor` 或漏重置计时器：

```go
// stepDownLocked 发现更大任期时更新任期并退回 Follower；调用方必须已持有 n.mu。
func (n *Node) stepDownLocked(term int, resetTimer bool) {
	n.CurrentTerm = term
	n.Role = Follower
	n.VotedFor = -1
	if resetTimer {
		n.resetTimeLocked()
	}
}

// becomeLeaderLocked 当选时初始化每个 peer 的复制进度；调用方必须已持有 n.mu。
func (n *Node) becomeLeaderLocked() {
	n.Role = Leader
	last := n.lastLogIndexLocked()
	n.NextIndex = make(map[int]int, len(n.peers))
	n.MatchIndex = make(map[int]int, len(n.peers))
	for _, peer := range n.peers {
		n.NextIndex[peer] = last + 1 // 乐观：假设 Follower 与自己一样新
		n.MatchIndex[peer] = 0       // 悲观：尚未确认任何日志
	}
	n.MatchIndex[n.ID] = last // 自己的日志天然与自己一致
}
```

### 3.4 并发拉票、防重复当选与过期回复过滤（`election.go`）

这段代码完整示范了 Raft 中最容易写错的三个要点：**锁外发 RPC**、**重拿锁后检查状态是否过期**、**锁内计票并原子切换角色防重复启动心跳**：

```go
func (n *Node) startElection(term int) {
	n.mu.Lock()
	if n.Role != Candidate || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}
	lastIndex := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()
	n.mu.Unlock()

	votes := 1 // 先算上自己的一票（后续读写全部受 n.mu 保护）
	majority := (len(n.peers)+1)/2 + 1

	for _, peer := range n.peers {
		go func(peer int) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateID:  n.ID,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			}
			reply, err := n.net.SendRequestVote(n.ID, peer, args)
			if err != nil {
				return // 网络不可达/丢包，回复内容无意义，直接忽略
			}

			n.mu.Lock()
			// 1) 铁律：回复里任期更大 → 立刻退位并重置计时器
			if reply.Term > n.CurrentTerm {
				n.stepDownLocked(reply.Term, true)
				n.mu.Unlock()
				return
			}

			// 2) 过滤过期回复：发 RPC 期间可能已当选、已收到心跳退位、或已进入下一任期
			if n.Role != Candidate || n.CurrentTerm != term || reply.Term != term {
				n.mu.Unlock()
				return
			}

			// 3) 锁内计票，过半瞬间切为 Leader（后续多余赞成票会在第 2 步因 Role != Candidate 退出，避免重复启动心跳）
			if !reply.VoteGranted {
				n.mu.Unlock()
				return
			}
			votes++
			won := votes >= majority
			if won {
				n.becomeLeaderLocked()
			}
			n.mu.Unlock()

			if won {
				n.startHeartbeat(term) // 锁外立刻发首轮心跳并进入心跳循环
			}
		}(peer)
	}
}
```

### 3.5 投票者处理逻辑（`election.go`）

投票必须同时满足 **3 个条件**：任期合法 + 候选人日志至少和自己一样新 + 本任期未投给别人。

```go
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &RequestVoteReply{}

	// 1) 任期比我小 → 直接拒绝
	if args.Term < n.CurrentTerm {
		reply.Term = n.CurrentTerm
		return reply
	}
	// 2) 任期比我大 → 退回 Follower 并清空选票
	// 注意：仅当原角色是 Leader 时才在退位时重置计时器（Leader 原本的 VoteDDL 早已过期，
	// 避免退位后即使下面拒票也立刻超时重选）；普通 Follower 不应被日志落后的高任期候选人白白重置计时器。
	if args.Term > n.CurrentTerm {
		n.stepDownLocked(args.Term, n.Role == Leader)
	}

	// 3) 安全规则一（选举限制）：先比最后一条日志任期，任期相同再比长度
	lastIndex := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()
	logUpToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)

	// 4) 一任期一票（重复请求同一候选人幂等同意）；真正投出票时重置选举计时器
	if logUpToDate && (n.VotedFor == -1 || n.VotedFor == args.CandidateID) {
		n.VotedFor = args.CandidateID
		n.resetTimeLocked()
		reply.VoteGranted = true
	}
	reply.Term = n.CurrentTerm
	return reply
}
```

### 3.6 当选后立即心跳与周期维持（`election.go`）

> **细节**：当选后必须**立刻发送第一轮心跳**，不能先等 100ms，否则可能还没来得及宣告当选就有 Follower 超时开启下一任期。

```go
func (n *Node) startHeartbeat(term int) {
	select {
	case <-n.stopCh:
		return
	default:
	}

	n.mu.Lock()
	if n.Role != Leader || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	n.sendAppendEntries(term) // 当选后立刻发第一轮

	t := time.NewTicker(heartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
			n.mu.Lock()
			alive := n.Role == Leader && n.CurrentTerm == term
			n.mu.Unlock()
			if !alive {
				return // 已退位或任期已变，自动结束旧心跳协程
			}
			n.sendAppendEntries(term)
		}
	}
}
```

---

## 4. 日志复制、冲突修复与快速回退

### 4.1 哨兵条目与日志匹配特性

每个节点的 `Log` 初始化为 `[]LogEntry{{Term: 0}}`（下标 `0` 是占位哨兵），真实日志从下标 `1` 开始：
- 与论文下标（1-based）完全对齐，消除空日志的边界特判；
- 最差回退到 `PrevLogIndex = 0, PrevLogTerm = 0`，双方下标 `0` 永远匹配。

**日志匹配特性（Log Matching Property）**：
1. 同一任期中，Leader 在同一下标最多只写一条日志且不会修改；
2. 每次追加都经过一致性检查（要求前一条下标和任期完全相同）。

由数学归纳法可得：**只要两个节点的日志在某个下标处任期相同，那么从下标 0 到该下标的所有日志必定完全一致。**

### 4.2 客户端写入入口 `Start`（`replication.go`）

- 非 Leader（包括选举分裂无主期间）**直接拒绝**（返回 `isLeader = false`），由客户端等待退避后重试；
- Leader 追加到自己日志、更新自己的 `MatchIndex[n.ID]`，**解锁后立刻触发一轮异步复制**，不必白等下一个 100ms 心跳周期。

```go
func (n *Node) Start(command string) (index, term int, isLeader bool) {
	n.mu.Lock()
	if n.Role != Leader {
		term = n.CurrentTerm
		n.mu.Unlock()
		return -1, term, false
	}
	n.Log = append(n.Log, LogEntry{Term: n.CurrentTerm, Command: command})
	if n.MatchIndex == nil {
		n.MatchIndex = make(map[int]int)
	}
	index = len(n.Log) - 1
	term = n.CurrentTerm
	n.MatchIndex[n.ID] = index
	hasNet := n.net != nil
	n.mu.Unlock()

	if hasNet {
		go n.sendAppendEntries(term) // 立即复制，降低写入延迟
	}
	return index, term, true
}
```

### 4.3 Follower 处理 `AppendEntries`（`replication.go`）

这段代码集中了日志复制接收方的 **5 个关键细节**：

1. **合法任期不清空同任期 `VotedFor`**：只有 `args.Term > n.CurrentTerm` 才清空 `VotedFor`；若 `args.Term == n.CurrentTerm`，即使是同任期 `Candidate` 也要退回 `Follower` 并重置计时器，但保留 `VotedFor`。
2. **一致性检查 + 快速回退提示**：
   - 日志太短（`PrevLogIndex >= len(n.Log)`）→ 返回 `ConflictTerm = -1, ConflictIndex = len(n.Log)`；
   - 该位置任期冲突 → 向前扫出该冲突任期的第一条下标，返回 `ConflictTerm` 和 `ConflictIndex`。
3. **逐条比对、遇冲突才截断（防乱序删日志）**：绝不能无脑 `n.Log = n.Log[:PrevLogIndex+1]`，否则网络乱序时（长包 R2 先到、短包 R1 后到）会把已追加甚至已提交的尾部日志误删。
4. **累积推进 `CommitIndex`**：Follower 只能将 `CommitIndex` 推进到 `min(args.LeaderCommit, args.PrevLogIndex + len(args.Entries))`——即**不能超过本次请求实际验证一致的最后一条**，避免把尾部尚未清理的脏日志误提交。
5. **事件驱动唤醒 `applier`**：`CommitIndex` 真正前移时才调用 `n.notifyApply()`。

```go
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.CurrentTerm {
		return &AppendEntriesReply{Term: n.CurrentTerm} // 过期 Leader，拒绝
	}
	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.VotedFor = -1
	}

	// 任期合法：确认 Leader 存活，Candidate 同任期也退回 Follower
	n.Role = Follower
	n.resetTimeLocked()

	// 一致性检查 + 快速回退提示
	if args.PrevLogIndex < 0 {
		return &AppendEntriesReply{Term: n.CurrentTerm}
	}
	if args.PrevLogIndex >= len(n.Log) {
		return &AppendEntriesReply{
			Term:          n.CurrentTerm,
			ConflictTerm:  -1,
			ConflictIndex: len(n.Log),
		}
	}
	if n.Log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := n.Log[args.PrevLogIndex].Term
		conflictIndex := args.PrevLogIndex
		for conflictIndex > 1 && n.Log[conflictIndex-1].Term == conflictTerm {
			conflictIndex--
		}
		return &AppendEntriesReply{
			Term:          n.CurrentTerm,
			ConflictTerm:  conflictTerm,
			ConflictIndex: conflictIndex,
		}
	}

	// 逐条比对：相同任期跳过，遇到任期冲突才截断并接上剩余条目
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(n.Log) {
			if n.Log[idx].Term == entry.Term {
				continue
			}
			n.Log = n.Log[:idx] // 发现冲突，截断此处及之后的所有脏日志
		}
		n.Log = append(n.Log, args.Entries[i:]...)
		break
	}

	// 推进提交水位线：不超过本次确认一致的最后一条
	lastNew := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > n.CommitIndex {
		newCommit := args.LeaderCommit
		if newCommit > lastNew {
			newCommit = lastNew
		}
		if newCommit > n.CommitIndex {
			n.CommitIndex = newCommit
			n.notifyApply()
		}
	}

	return &AppendEntriesReply{Term: n.CurrentTerm, Success: true}
}
```

### 4.4 Leader 发送日志与快速回退（`replication.go`）

**三个容易踩坑的点**：
1. **锁内拷贝每个 peer 的切片**：`append([]LogEntry(nil), n.Log[next:]...)`，避免和 `n.Log` 共享底层数组。
2. **成功回复更新 `MatchIndex` 不能用 `len(n.Log)-1`**：等回复期间 Leader 可能又追加了新日志；必须用本次请求实际确认的位置 `args.PrevLogIndex + len(args.Entries)`，并且只增不减（防乱序回复把 `MatchIndex` 倒退）。
3. **失败回退加守卫 `n.NextIndex[peer] == req.prevIndex+1`**：防止针对同一位置的重复失败回复反复修改 `NextIndex`。

```go
func (n *Node) sendAppendEntries(term int) {
	type request struct {
		peer      int
		prevIndex int
		prevTerm  int
		entries   []LogEntry
		commit    int
	}

	n.mu.Lock()
	if n.Role != Leader || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}
	last := len(n.Log) - 1
	reqs := make([]request, 0, len(n.peers))
	for _, peer := range n.peers {
		next := n.NextIndex[peer]
		if next < 1 {
			next = 1
		}
		if next > last+1 {
			next = last + 1
		}
		prevIndex := next - 1
		reqs = append(reqs, request{
			peer:      peer,
			prevIndex: prevIndex,
			prevTerm:  n.Log[prevIndex].Term,
			entries:   append([]LogEntry(nil), n.Log[next:]...), // 必须独立拷贝
			commit:    n.CommitIndex,
		})
	}
	n.mu.Unlock()

	for _, req := range reqs {
		go func(req request) {
			args := &AppendEntriesArgs{
				Term:         term,
				PrevLogIndex: req.prevIndex,
				PrevLogTerm:  req.prevTerm,
				Entries:      req.entries,
				LeaderCommit: req.commit,
			}
			reply, err := n.net.SendAppendEntries(n.ID, req.peer, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// 1) 铁律：发现更大任期立刻退位
			if reply.Term > n.CurrentTerm {
				n.stepDownLocked(reply.Term, true)
				return
			}
			// 2) 过滤过期回复
			if n.Role != Leader || n.CurrentTerm != term {
				return
			}

			// 3) 成功：单调推进 MatchIndex，顺带尝试推进 CommitIndex
			if reply.Success {
				newMatch := args.PrevLogIndex + len(args.Entries)
				if newMatch > n.MatchIndex[req.peer] {
					n.MatchIndex[req.peer] = newMatch
				}
				n.NextIndex[req.peer] = n.MatchIndex[req.peer] + 1
				n.advanceCommitLocked()
				return
			}

			// 4) 一致性检查失败：按快速回退提示跳过整段缺失或冲突任期
			if n.NextIndex[req.peer] == req.prevIndex+1 {
				if reply.ConflictIndex > 0 {
					next := reply.ConflictIndex
					if reply.ConflictTerm > 0 {
						// 若 Leader 也包含该冲突任期，直接从该任期最后一条的下一格开始发
						for i := len(n.Log) - 1; i >= 1; i-- {
							if n.Log[i].Term == reply.ConflictTerm {
								next = i + 1
								break
							}
						}
					}
					if next < 1 {
						next = 1
					}
					n.NextIndex[req.peer] = next
				} else if n.NextIndex[req.peer] > 1 {
					n.NextIndex[req.peer]--
				}
			}
		}(req)
	}
}
```

#### 快速回退 2 轮追平推演

```
下标:      0    1      2        3        4        5
Leader:   [0] [1:a] [4:x1]   [4:x2]   [4:x3]   [4:x4]    (初始 nextIndex = 6)
Follower: [0] [1:a] [2:d1]   [2:d2]   [2:d3]   [2:d4]    (4 条旧任期脏日志)
```

| 轮次 | Leader 发送 | Follower 响应 | Leader 更新 `nextIndex` |
|:---:|---|---|---|
| 第 1 轮 | `PrevLogIndex=5, PrevLogTerm=4, Entries=[]` | 下标 5 任期是 2 ≠ 4 → 往前找到任期 2 首条下标 2，回复 `ConflictTerm=2, ConflictIndex=2` | Leader 查自己日志没有任期 2 → 直接把 `nextIndex` 从 **6 跳到 2**（跳过全部 4 条脏日志） |
| 第 2 轮 | `PrevLogIndex=1, PrevLogTerm=1, Entries=[x1..x4]` | 下标 1 匹配 → 截断下标 2..5 的脏日志并接上 `x1..x4` → 回复 `Success=true` | `MatchIndex=5, NextIndex=6`，一次性追平 |

*(如果按逐格回退，这一段需要失败 4 轮 + 成功 1 轮共 5 轮；如果冲突了 1000 条旧日志，快速回退依然只需 2 轮。)*

---

## 5. 提交推进与事件驱动应用

### 5.1 双水位线与“类 TCP 累积确认”

```
Log:  [0]  [1]  [2]  [3]  [4]  [5]
                     ^         ^
                LastApplied  CommitIndex
           (已送进 ApplyCh)  (已过半持久化，永不丢失)
```

- **永远满足** `LastApplied <= CommitIndex`。
- **类似 TCP 累积确认**：Leader 不需要逐条发“提交下标 2”“提交下标 3”，只需在 `AppendEntries` 里带上最新水位线 `LeaderCommit = 3`。即使上一任 Leader 提交下标 2 后还没广播就宕机，新 Leader 提交当前任期的下标 3 后，Follower 收到 `LeaderCommit = 3` 会一次性把下标 2 和 3 按顺序全部应用。

### 5.2 Leader 推进 `CommitIndex`（`commit.go`）

从末尾往前找最大的 `idx`：既要超过半数节点的 `MatchIndex >= idx`，**又必须满足 `n.Log[idx].Term == n.CurrentTerm`**（安全规则二，原因见第 6 章 Figure 8）：

```go
func (n *Node) advanceCommitLocked() {
	last := len(n.Log) - 1
	clusterSize := len(n.peers) + 1

	for idx := last; idx > n.CommitIndex; idx-- {
		// 安全规则二：只直接提交当前任期的日志；旧任期日志随当前任期日志间接提交
		if n.Log[idx].Term != n.CurrentTerm {
			continue
		}
		count := 1 // Leader 自己算一票
		for _, peer := range n.peers {
			if n.MatchIndex[peer] >= idx {
				count++
			}
		}
		if count > clusterSize/2 {
			n.CommitIndex = idx
			n.notifyApply()
			return
		}
	}
}
```

### 5.3 事件驱动 `applier` 与锁外发送（`commit.go`）

- **为什么用容量为 1 的 `applyNotify`？**
  - `notifyApply()` 使用 `select { case n.applyNotify <- struct{}{}: default: }`，永远不会阻塞持锁调用方；
  - 哪怕 `applier` 正在锁外往 `ApplyCh` 发消息期间又有新日志提交，缓冲槽里会留住 1 个信号，`applier` 回到循环立刻再扫一次，**零轮询、零漏唤醒**；
  - 配合 `case <-n.stopCh:`，退出时比 `sync.Cond` 更简洁安全。
- **为什么要锁外写 `ApplyCh`？**
  - 如果状态机消费慢导致 `ApplyCh` 满而阻塞，持锁发送会把整个节点锁死（收不了心跳也投不了票）。因此只在锁内拷贝消息切片并推进 `LastApplied`，解锁后再逐条发送。

```go
func (n *Node) applier() {
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyNotify:
			n.applyCommitted()
		}
	}
}

func (n *Node) applyCommitted() {
	n.mu.Lock()
	end := n.CommitIndex
	if end >= len(n.Log) {
		end = len(n.Log) - 1
	}
	if end <= n.LastApplied {
		n.mu.Unlock()
		return
	}

	start := n.LastApplied + 1
	msgs := make([]ApplyMsg, 0, end-start+1)
	for i := start; i <= end; i++ {
		entry := n.Log[i]
		msgs = append(msgs, ApplyMsg{
			Index:   i,
			Term:    entry.Term,
			Command: entry.Command,
		})
	}
	n.LastApplied = end
	n.mu.Unlock()

	for _, msg := range msgs {
		select {
		case n.ApplyCh <- msg:
		case <-n.stopCh:
			return
		}
	}
}
```

---

## 6. 安全性图解：为什么两条规则缺一不可

只实现“选举 + 复制 + 多数派提交”还不够安全：在特定故障顺序下，**已经提交给客户端的数据仍可能被新 Leader 覆盖**。下面用论文原图画法彻底讲清两条救命规则。

### 6.1 读图约定（先消除所有看图歧义）

```
        1  2  3
  S1   [1][2][4]*
  S2   [1][2]
  S3   [1]
```

- **每一行是一台服务器**，从左往右是它的日志；**顶部的 `1 2 3` 是日志下标**。
- **方框里的数字是该日志写入时的任期号**（不是命令内容）。
- `*` 表示该阶段结束时的 Leader，`x` 表示宕机/断网，`--` 表示日志为空。
- **关键约定：每一格 `(a)` `(b)` `(c)` 画的都是“该阶段所有动作（选举 + 写入/复制）全部完成后的最终快照”**，而不是拉票那一瞬间的状态。

---

### 6.2 规则一：选举限制（解决“日志落后节点当选覆盖已提交数据”）

#### 反例场景（3 节点 A、B、C，假设没有规则一）

```
       (a)           (b)           (c)
        1             1             1
  A    [1]*          [1] x         [1] x
  B    [1]           [1]           [2]
  C    -- x          --*           [2]*
```

| 阶段快照 | 发生了什么 |
|:---:|---|
| **(a)** | A 是任期 1 的 Leader，写入 `x=1` 到下标 1 并复制给 B（2/3 过半，**已提交**）。C 断网，日志为空。 |
| **(b)** | A 挂了。C 恢复后以任期 2 向 B 拉票。如果没有规则一，B 本任期未投票就投给 C，**日志为空的 C 当选**。 |
| **(c)** | C 收到新命令 `y=2` 写在下标 1（任期 2），复制给 B 时覆盖掉 B 的 `[1]`。**已提交的 `x=1` 永久丢失！** |

#### 规则一（对应 `election.go` 的 `HandleRequestVote`）

> **投票者只把票投给日志“至少和自己一样新”的候选人：**
>
> ```go
> logUpToDate := args.LastLogTerm > lastTerm ||
>     (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)
> ```

**安全性证明**：已提交日志必在多数派 A 上，当选必须拿到多数派 B 的选票；A 与 B 必有重叠节点，它手里有已提交日志，会拒绝任何日志比自己旧的候选人。因此**能当选的人一定拥有所有已提交日志**。回到图 (b)：B 的日志 `(Term=1, Index=1)` 比 C（空）新，B 拒绝投票，C 无法当选，最终 B 当选保住 `x=1`。

---

### 6.3 规则二：只直接提交当前任期日志（论文 Figure 8 完整拆解）

就算加上了规则一，如果 Leader 允许通过“数副本过半”去**直接提交旧任期的日志**，依然会丢数据。下面是论文中著名的 **Figure 8**（5 节点 S1～S5）：

![Raft 论文 Figure 8](docs/images/raft-figure8.png)

对应的等宽文字版（与上图逐格一致）：

```
       (a)          (b)          (c)          (d)          (e)
        1  2         1  2         1  2  3      1  2  3      1  2  3
  S1   [1][2]*      [1][2] x     [1][2][4]*   [1][3]       [1][2][4]*
  S2   [1][2]       [1][2]       [1][2]       [1][3]       [1][2][4]
  S3   [1]          [1]          [1][2]       [1][3]       [1][2][4]
  S4   [1]          [1]          [1]          [1][3]       [1]
  S5   [1]          [1][3]*      [1][3] x     [1][3]*      [1][3]
```

> **消除两大常见误解：**
> 1. **关于图 (b) 和图 (c) 的时间顺序**：节点只有在**当选 Leader 之后**才能写新日志！所以图 (b) 中 S5 **拉票时**手里只有 `[1]`（当选后才写下 `[3]`）；图 (c) 中 S1 **拉票时**手里只有 `[1][2]`（还没写 `[4]`），当选任期 4 的 Leader **之后**才复制 `[2]` 给 S3 并写下 `[4]`。
> 2. **关于图 (d) 和图 (e) 的关系**：**(d) 和 (e) 不是先后步骤，而是从 (c) 出发的两种互斥结局**——(d) 是“错误提交旧任期日志”导致的灾难，(e) 是“遵守规则二”的正确结果。

#### 前半段推演：(a) → (b) → (c)

| 阶段快照 | 慢动作过程（注意选举与写入的先后顺序） | 谁投的票？为什么符合规则一？ |
|:---:|---|---|
| **(a)** | S1 当选任期 2 Leader → 在下标 2 写 `[2]` → 只来得及复制给 S2。 | —— |
| **(b)** | S1 宕机 → S5 **拿着 `[1]` 拉票**，当选任期 3 Leader → 当选后在下标 2 写 `[3]`（未复制出去）。 | S3、S4、S5 投票。拉票时三者最后一条都是 `[1]`，一样新，符合规则一。 |
| **(c)** | S5 宕机 → S1 恢复，**拿着 `[1][2]` 拉票**（此时还没有 `[4]`！）当选任期 4 Leader → 当选后把旧的 `[2]` 复制给 S3，同时收到新命令在自己下标 3 写下 `[4]`（尚未复制）。 | S1、S2、S3 投票。拉票时 S1 最后一条是 `[2]`，比 S3 的 `[1]` 新、与 S2 一样新，符合规则一。 |

⚠️ **生死分叉点在图 (c)**：此时旧任期日志 `[2]` 已经存在于 S1、S2、S3（3/5 过半！），S1 能不能直接宣布“下标 2 已提交”？

#### 两种互斥结局对比：(c) → (d) ❌ vs (c) → (e) ✅

| 结局 | 发生了什么 | 为什么会发生 / 为什么安全 |
|:---:|---|---|
| **(d) ❌ 灾难** | **假如 S1 靠数副本直接提交了旧的 `[2]`**，随后 S1 宕机。S5 恢复后以任期 5 发起选举当选，并用自己的 `[3]` 覆盖了所有人下标 2 的 `[2]`（S1 恢复后也会被覆盖）。 | S2、S3、S4 投票给 S5：因为 S5 最后一条是 `[3]`，任期 3 > S2/S3 的 `[2]` > S4 的 `[1]`，**规则一拦不住！已提交的 `[2]` 永久丢失。** |
| **(e) ✅ 安全** | **S1 忍住不提交旧的 `[2]`**，直到把**当前任期 4 的 `[4]`** 也复制到多数派（S1、S2、S3），提交下标 3 时顺带间接提交下标 2。 | 此后 S5 再想当选：S1、S2、S3 最后一条都是 `[4]`，任期 4 > S5 的 `[3]`，全部拒绝投票。S5 最多拿 2 票永远选不上，**`[2]` 彻底安全！** |

> **一句话本质**：**旧任期日志副本过半 ≠ 安全**，因为它挡不住手里握着更大旧任期日志（`[3]`）的候选人；**只有当前任期日志（`[4]`）过半**，才能保证多数派的日志末尾任期都不小于当前任期，彻底封死任何不含该日志的候选人。

#### 规则二（对应 `commit.go` 的 `advanceCommitLocked`）

> **Leader 只能通过“数副本过半”直接提交当前任期（`log[N].Term == CurrentTerm`）的日志；旧任期日志在当前任期新日志提交后跟着间接提交。**

*工程补充*：如果新 Leader 当选后一直没有客户端写入，旧任期已复制过半的日志会暂时卡在未提交状态。工业实现（如 etcd、HashiCorp Raft）的通用解法是**新 Leader 当选后立刻追加一条当前任期的空操作日志（`no-op`）**，一旦它过半提交，前面所有历史日志瞬间全部累积提交。

---

## 7. Go 并发设计与防坑速查

### 7.1 项目内全部协程清单

| 协程 | 启动位置 | 职责 | 退出条件 |
|---|---|---|---|
| `ticker()` | `main.go` / `cluster.start()`（每节点 1 个常驻） | 每 10ms 巡检 `VoteDDL` | `<-n.stopCh` |
| `applier()` | `NewNode()`（每节点 1 个常驻） | 监听 `applyNotify` 把已提交日志发往 `ApplyCh` | `<-n.stopCh` |
| `startElection()` | `ticker()` 超时时（短命） | 给每个 peer 派发拉票协程 | 派发完毕立即退出 |
| 拉票协程 → `startHeartbeat()` | `startElection()`（每 peer 1 个） | 并行发 `RequestVote`；**凑齐多数票的那一个**原地转入 `startHeartbeat` 成为该任期心跳协程 | 回复处理完 / 退位 / 任期变化 / `<-n.stopCh` |
| 复制/心跳协程 | `sendAppendEntries()`（每轮每 peer 1 个） | 并行发 `AppendEntries`、更新进度或快速回退 | 回复处理完或网络出错 |

### 7.2 协程之间怎么通信？（消除 Go 并发核心误解）

> **Go 的协程（goroutine）没有 ID，也不按“协程身份”点名通信。** 协程只负责跑代码，**共享对象指针**和 **channel** 才是它们的“见面地点”：

1. **共享内存 + 互斥锁**：
   - 同节点内的 `ticker`、拉票协程、心跳协程、以及**其他节点发来 RPC 时直接进入 `Handle*` 的协程**，都共同持有同一个 `*Node` 指针，通过 `n.mu` 排队读写状态。
   - **跨节点模拟 RPC**：Node 1 的拉票/复制协程通过 `net.nodes[2]` 拿到 Node 2 的 `*Node` 指针，**亲自执行** `node2.Handle*(args)`，加 Node 2 的锁改状态并拿返回值——并不是发消息给 Node 2 的某个协程。
2. **Channel 传信号**：
   - `n.stopCh`：利用 **“关闭已打开的 channel 会立刻唤醒所有阻塞在 `<-ch` 的协程”** 这一特性，实现一对多广播退出。
   - `n.applyNotify`：容量为 1 的缓冲 channel，用来通知 `applier` 醒来消费新提交日志。
   - `n.ApplyCh`：将有序的 `ApplyMsg` 交付给上层状态机消费者。

### 7.3 并发编程四条铁律（Code Review 必查清单）

1. **绝不持锁做阻塞操作**：发 RPC、写无把握的 channel、`time.Sleep`、打可能重入锁的日志之前，必须先 `Unlock()`。
2. **重新拿到锁后先验“世界没变”**：解锁发 RPC 期间角色和任期随时可能变化，回来加锁后第一件事检查 `n.Role` 和 `n.CurrentTerm`（以及 `reply.Term`），过期回复直接丢弃。
3. **跨协程传递的切片必须拷贝**：发送 `Entries` 时必须 `append([]LogEntry(nil), n.Log[next:]...)`，否则后续 `n.Log` 被修改或截断会引发数据竞争。
4. **每个常驻协程都要可回收**：所有循环监听 `<-n.stopCh`，并在测试中通过 `t.Cleanup(c.stop)` 或 `defer n.Stop()` 自动关闭，防止协程泄漏污染后续测试。

---

## 8. 测试矩阵与常用命令

本仓库 6 个测试文件共 **46 项测试**，完整覆盖从单元逻辑、崩溃重启恢复到网络分区、丢包乱序的故障压测：

| 测试文件 | 覆盖范围 | 代表性测试 |
|---|---|---|
| `raft_test.go` | 投票基础规则、网络离线、随机超时、第 5 课选举验收 | `TestElectionPicksOneLeader`、`TestTermStableAfterElection`、`TestLeaderFailover`、`TestOldLeaderStepsDown`、`TestMinorityCannotElect` |
| `election_test.go` | 第 9 课安全规则一（日志新旧表驱动 + 场景一复现） | `TestHandleRequestVoteUsesLogFreshness`、`TestStaleNodeCannotWinElection` |
| `replication_test.go` | 日志初始化、`Start`、一致性检查、乱序防删尾、回退修复、快速回退、旧 Leader 脏日志覆盖 | `TestHandleAppendEntriesKeepsNewerTail`、`TestFollowerCatchesUp`、`TestOldLeaderLogsAreDiscarded`、`TestFastRollbackSkipsConflictTerm` |
| `commit_test.go` | 提交应用、少数派不提交、第 9 课安全规则二（Figure 8） | `TestCommitAndApply`、`TestNoCommitWithoutMajority`、`TestCommitOnlyCurrentTerm` |
| `persist_test.go` | 内存/文件持久化、防同任期双投、Follower/Leader/全集群崩溃重启、`LeaderID`、单节点集群、回退单调性 | `TestFilePersisterRoundTrip`、`TestRestartPreservesVotedFor`、`TestCrashAndRestartFollower`、`TestCrashAndRestartLeader`、`TestAllNodesCrashAndRestart`、`TestLeaderIDTracking`、`TestSingleNodeCluster` |
| `scenario_test.go` | 第 10 课综合故障剧本（内置 `applyTracker` 全集群同下标一致性断言） | `TestScenarioLeaderChurn`、`TestScenarioFiveWithTwoDown`、`TestScenarioFiveWithThreeDown`、`TestScenarioMinorityPartition`、`TestScenarioPacketLoss`、`TestScenarioRandomDelay` |

```bash
go vet ./...                                # 静态检查
go test -v -count=1 ./...                   # 全量单次运行（禁用测试缓存）
go test -count=10 -run TestScenario ./...   # 故障剧本 10 轮连续压测
go test -race ./...                         # 数据竞争检测（需本机开启 cgo / 安装 gcc）
```

---

## 附录：Raft Figure 2 中文规则速查卡

> 对照论文 Figure 2（扩展版第 4 页），调试与 Review 时的唯一权威依据。

### 所有节点通用
- 若 `CommitIndex > LastApplied`：`LastApplied++`，将 `Log[LastApplied]` 应用到状态机。
- **任期铁律**：任何 RPC 请求或回复中若 `T > CurrentTerm`，立刻设 `CurrentTerm = T`、退回 `Follower` 并清空 `VotedFor = -1`。

### Follower
- 响应来自 Candidate 和 Leader 的 RPC。
- 选举超时内未收到合法 Leader 的 `AppendEntries`，且未投票给任何 Candidate → 转为 `Candidate`。

### Candidate
- 转为 Candidate 时立刻执行 4 件事：`CurrentTerm++`、投给自己（`VotedFor = ID`）、重置选举计时器、并发向所有 peer 发送 `RequestVote`。
- 收到超过半数赞成票 → 成为 `Leader`。
- 收到任期 ≥ 自己的 `AppendEntries` → 退回 `Follower`。
- 选举超时未分胜负 → 开启新一轮选举。

### Leader
- 当选后立刻向所有 peer 发送首轮 `AppendEntries`（心跳），随后每隔心跳间隔发送。
- 收到客户端命令：追加到自己日志，提交并应用到状态机后回复客户端。
- 对每个 peer：若 `lastLogIndex >= NextIndex[peer]`，发送从 `NextIndex[peer]` 开始的日志切片：
  - 成功：更新 `MatchIndex[peer]` 和 `NextIndex[peer]`；
  - 因日志不一致失败：回退 `NextIndex[peer]`（支持按 `ConflictTerm`/`ConflictIndex` 快速回退）并重试。
- 若存在 `N > CommitIndex`，多数节点的 `MatchIndex >= N` **且 `Log[N].Term == CurrentTerm`** → 推进 `CommitIndex = N`。

### `RequestVote` 接收者
1. `args.Term < CurrentTerm` → 拒绝（`VoteGranted = false`）。
2. `VotedFor` 为空或等于 `args.CandidateID`，**且**候选人日志至少和自己一样新（先比 `LastLogTerm`，再比 `LastLogIndex`）→ 同意投票并重置选举计时器。

### `AppendEntries` 接收者
1. `args.Term < CurrentTerm` → 拒绝（`Success = false`）。
2. `PrevLogIndex` 越界，或 `Log[PrevLogIndex].Term != PrevLogTerm` → 拒绝（附带 `ConflictTerm`/`ConflictIndex`）。
3. 逐条比对已有日志与 `args.Entries`：遇到同下标任期不同时，删除该位置及之后所有条目。
4. 追加 `args.Entries` 中尚未拥有的新条目。
5. 若 `args.LeaderCommit > CommitIndex`：令 `CommitIndex = min(args.LeaderCommit, 本次确认一致的最后一条下标)`。

### 生产级扩展方向（进阶参考）
1. ~~**持久化（Persistence）**~~ ✅ 已实现（见 `persist.go`：`MemoryPersister` + 原子写盘 `FilePersister`，在回复任何 RPC 前持久化 `CurrentTerm`、`VotedFor`、`Log`）。
2. **当选写 `no-op` 空日志**：新 Leader 上任立刻追加一条当前任期空日志，加速提交旧任期残留日志。
3. **日志压缩与快照（`InstallSnapshot` RPC）**：防止日志无限增长，让长期宕机节点通过加载快照快速追平。
4. **PreVote（预投票）**：防止孤立断网节点不断自增 `CurrentTerm`，重连后无故逼退健康 Leader。
5. **真实网络与 KV 状态机**：将 `Network` 替换为 gRPC / `net/rpc`，在 `ApplyCh` 后接入支持 `(ClientID, SeqNum)` 幂等去重的同步 KV 状态机（等状态机应用后再回复客户端）。

### 延伸资料
- 📄 [Raft 论文扩展版（In Search of an Understandable Consensus Algorithm）](https://raft.github.io/raft.pdf)
- 🎮 [Raft 交互式动画演示](https://thesecretlivesofdata.com/raft/) / [raft.github.io 模拟器](https://raft.github.io/)
- 📝 [Students' Guide to Raft（MIT 助教避坑指南）](https://thesquareplanet.com/blog/students-guide-to-raft/)
- 🎓 [MIT 6.5840 Lab 3: Raft](https://pdos.csail.mit.edu/6.824/)
