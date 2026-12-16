package main

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// crashableCluster 支持真正“销毁旧节点 + 从同一 Persister 重建新节点”的测试集群。
type crashableCluster struct {
	net        *Network
	nodes      []*Node
	persisters map[int]*MemoryPersister
	peersOf    map[int][]int
}

func newCrashableCluster(t *testing.T, n int) *crashableCluster {
	t.Helper()
	net := NewNetwork()
	c := &crashableCluster{
		net:        net,
		persisters: make(map[int]*MemoryPersister, n),
		peersOf:    make(map[int][]int, n),
	}
	for id := 1; id <= n; id++ {
		peers := make([]int, 0, n-1)
		for other := 1; other <= n; other++ {
			if other != id {
				peers = append(peers, other)
			}
		}
		p := NewMemoryPersister()
		node := NewNodeWithPersister(id, peers, net, p)
		c.persisters[id] = p
		c.peersOf[id] = peers
		c.nodes = append(c.nodes, node)
		net.AddNode(node)
	}
	t.Cleanup(c.stop)
	return c
}

func (c *crashableCluster) start() {
	for _, n := range c.nodes {
		go n.ticker()
	}
}

func (c *crashableCluster) stop() {
	for _, n := range c.nodes {
		n.Stop()
	}
}

func (c *crashableCluster) nodeByID(id int) *Node {
	for _, n := range c.nodes {
		if n.ID == id {
			return n
		}
	}
	return nil
}

func (c *crashableCluster) leaders() []*Node {
	var out []*Node
	for _, n := range c.nodes {
		if !c.net.IsOnline(n.ID) {
			continue
		}
		if _, isLeader := n.Status(); isLeader {
			out = append(out, n)
		}
	}
	return out
}

func (c *crashableCluster) waitSingleLeader(t *testing.T, timeout time.Duration) *Node {
	t.Helper()
	waitUntil(t, timeout, func() bool { return len(c.leaders()) == 1 })
	return c.leaders()[0]
}

// crash 模拟进程彻底崩溃：停掉后台协程并从网络断开。
func (c *crashableCluster) crash(id int) {
	c.net.SetNodeOnline(id, false)
	if n := c.nodeByID(id); n != nil {
		n.Stop()
	}
}

// restart 使用同一块 Persister 重建全新 Node 实例并重新入网。
func (c *crashableCluster) restart(id int) *Node {
	node := NewNodeWithPersister(id, c.peersOf[id], c.net, c.persisters[id])
	for i, old := range c.nodes {
		if old.ID == id {
			c.nodes[i] = node
			break
		}
	}
	c.net.AddNode(node)
	c.net.SetNodeOnline(id, true)
	go node.ticker()
	return node
}

// ---------- 持久化单元测试 ----------

func TestFilePersisterRoundTrip(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "node1-state.json")
	p := NewFilePersister(statePath)

	n1 := NewNodeWithPersister(1, []int{2, 3}, nil, p)
	defer n1.Stop()

	// 写入任期、选票和日志（模拟收到投票与日志追加）
	if r := n1.HandleRequestVote(&RequestVoteArgs{Term: 4, CandidateID: 2}); !r.VoteGranted {
		t.Fatalf("首次投票应当同意: %+v", r)
	}
	if r := n1.HandleAppendEntries(&AppendEntriesArgs{
		Term:         5,
		LeaderID:     3,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []LogEntry{
			{Term: 5, Command: "k1=v1"},
			{Term: 5, Command: "k2=v2"},
		},
		LeaderCommit: 2,
	}); !r.Success {
		t.Fatalf("AppendEntries 应当成功: %+v", r)
	}
	n1.Stop()

	// 使用同一文件重新构造节点，验证持久态恢复、易失态归零
	n2 := NewNodeWithPersister(1, []int{2, 3}, nil, NewFilePersister(statePath))
	defer n2.Stop()

	st := n2.Snapshot()
	if st.CurrentTerm != 5 || st.VotedFor != -1 {
		t.Fatalf("恢复状态错误: %+v, want term=5 votedFor=-1", st)
	}
	if st.Role != Follower || st.CommitIndex != 0 || st.LastApplied != 0 || st.LeaderID != -1 {
		t.Fatalf("易失状态应重置: %+v", st)
	}
	wantLog := []LogEntry{{Term: 0}, {Term: 5, Command: "k1=v1"}, {Term: 5, Command: "k2=v2"}}
	if got := logOf(n2); !sameLog(got, wantLog) {
		t.Fatalf("恢复日志 = %+v, want %+v", got, wantLog)
	}
}

// 验证 Figure 2 持久化规则：节点给 A 投票后崩溃重启，同任期绝不能再投给 B。
func TestRestartPreservesVotedFor(t *testing.T) {
	p := NewMemoryPersister()

	n1 := NewNodeWithPersister(1, []int{2, 3}, nil, p)
	if r := n1.HandleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: 2}); !r.VoteGranted {
		t.Fatalf("首次投票应当同意: %+v", r)
	}
	n1.Stop()

	// 崩溃重启
	n2 := NewNodeWithPersister(1, []int{2, 3}, nil, p)
	defer n2.Stop()

	if r := n2.HandleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: 3}); r.VoteGranted || r.Term != 3 {
		t.Fatalf("重启后同任期不能投给第二个候选人: %+v", r)
	}
	if r := n2.HandleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: 2}); !r.VoteGranted || r.Term != 3 {
		t.Fatalf("重启后重复请求原候选人应当幂等同意: %+v", r)
	}
}

// ---------- 崩溃重启集成测试 ----------

func TestCrashAndRestartFollower(t *testing.T) {
	c := newCrashableCluster(t, 3)
	c.start()
	leader := c.waitSingleLeader(t, 2*time.Second)

	// 先提交 3 条命令
	for i := 1; i <= 3; i++ {
		if _, _, ok := leader.Start(fmt.Sprintf("f%d", i)); !ok {
			t.Fatalf("Start(f%d) 失败", i)
		}
	}
	for _, n := range c.nodes {
		collectApply(t, n, 3, 2*time.Second)
	}

	// 找到一台 Follower 让其崩溃
	var followerID int
	for _, n := range c.nodes {
		if n.ID != leader.ID {
			followerID = n.ID
			break
		}
	}
	c.crash(followerID)

	// 离线期间再提交 3 条命令
	for i := 4; i <= 6; i++ {
		if _, _, ok := leader.Start(fmt.Sprintf("f%d", i)); !ok {
			t.Fatalf("Start(f%d) 失败", i)
		}
	}
	waitUntil(t, 2*time.Second, func() bool {
		return leader.Snapshot().CommitIndex >= 6
	})

	// 重启该 Follower：应先从持久态带回 f1..f3，再从 Leader 补齐 f4..f6
	restarted := c.restart(followerID)
	if len(logOf(restarted)) < 4 {
		t.Fatalf("重启后未恢复历史日志: %+v", logOf(restarted))
	}

	msgs := collectApply(t, restarted, 6, 3*time.Second)
	for i, msg := range msgs {
		want := fmt.Sprintf("f%d", i+1)
		if msg.Index != i+1 || msg.Command != want {
			t.Fatalf("重启 Follower 第 %d 条应用 = %+v, want index=%d cmd=%s", i+1, msg, i+1, want)
		}
	}
}

func TestCrashAndRestartLeader(t *testing.T) {
	c := newCrashableCluster(t, 3)
	c.start()
	oldLeader := c.waitSingleLeader(t, 2*time.Second)

	for _, cmd := range []string{"l1", "l2"} {
		if _, _, ok := oldLeader.Start(cmd); !ok {
			t.Fatalf("旧 Leader Start(%q) 失败", cmd)
		}
	}
	for _, n := range c.nodes {
		collectApply(t, n, 2, 2*time.Second)
	}

	// 崩溃旧 Leader，等待新 Leader 上位并写入新数据
	oldID := oldLeader.ID
	c.crash(oldID)

	waitUntil(t, 3*time.Second, func() bool {
		ls := c.leaders()
		return len(ls) == 1 && ls[0].ID != oldID
	})
	newLeader := c.leaders()[0]
	for _, cmd := range []string{"l3", "l4"} {
		if _, _, ok := newLeader.Start(cmd); !ok {
			t.Fatalf("新 Leader Start(%q) 失败", cmd)
		}
	}
	waitUntil(t, 2*time.Second, func() bool {
		return newLeader.Snapshot().CommitIndex >= 4
	})

	// 重启旧 Leader，验证它与集群最终一致且按序应用全部 4 条日志
	restarted := c.restart(oldID)
	msgs := collectApply(t, restarted, 4, 3*time.Second)
	want := []string{"l1", "l2", "l3", "l4"}
	for i, cmd := range want {
		if msgs[i].Index != i+1 || msgs[i].Command != cmd {
			t.Fatalf("重启旧 Leader 第 %d 条应用 = %+v, want index=%d cmd=%s", i+1, msgs[i], i+1, cmd)
		}
	}
}

func TestAllNodesCrashAndRestart(t *testing.T) {
	c := newCrashableCluster(t, 3)
	c.start()
	leader := c.waitSingleLeader(t, 2*time.Second)

	for _, cmd := range []string{"a1", "a2", "a3"} {
		if _, _, ok := leader.Start(cmd); !ok {
			t.Fatalf("Start(%q) 失败", cmd)
		}
	}
	for _, n := range c.nodes {
		collectApply(t, n, 3, 2*time.Second)
	}

	// 全集群同时断电崩溃
	for id := 1; id <= 3; id++ {
		c.crash(id)
	}

	// 全部从各自的 Persister 重启
	for id := 1; id <= 3; id++ {
		c.restart(id)
	}

	// 选出新 Leader 后继续写入新命令（顺带触发历史日志重新提交与应用）
	newLeader := c.waitSingleLeader(t, 3*time.Second)
	for _, cmd := range []string{"a4", "a5"} {
		if _, _, ok := newLeader.Start(cmd); !ok {
			t.Fatalf("全集群重启后 Start(%q) 失败", cmd)
		}
	}

	want := []string{"a1", "a2", "a3", "a4", "a5"}
	for _, n := range c.nodes {
		msgs := collectApply(t, n, len(want), 3*time.Second)
		for i, cmd := range want {
			if msgs[i].Index != i+1 || msgs[i].Command != cmd {
				t.Fatalf("全集群重启后节点 %d 第 %d 条应用 = %+v, want index=%d cmd=%s",
					n.ID, i+1, msgs[i], i+1, cmd)
			}
		}
	}
}

// ---------- Figure 2 补齐项与边界测试 ----------

func TestLeaderIDTracking(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	l1 := waitSingleLeader(t, c, 2*time.Second)

	waitUntil(t, 2*time.Second, func() bool {
		for _, n := range c.nodes {
			if n.Snapshot().LeaderID != l1.ID {
				return false
			}
		}
		return true
	})

	// 断开旧 Leader，切换新 Leader 后所有在线节点更新 LeaderID
	c.net.SetNodeOnline(l1.ID, false)
	waitUntil(t, 2*time.Second, func() bool {
		ls := c.leaders()
		return len(ls) == 1 && ls[0].ID != l1.ID
	})
	l2 := c.leaders()[0]

	// 恢复旧 Leader，验证全部 3 台最终指向 l2
	c.net.SetNodeOnline(l1.ID, true)
	waitUntil(t, 2*time.Second, func() bool {
		for _, n := range c.nodes {
			if n.Snapshot().LeaderID != l2.ID {
				return false
			}
		}
		return true
	})
}

func TestSingleNodeCluster(t *testing.T) {
	c := newCluster(t, 1)
	c.start()

	leader := waitSingleLeader(t, c, 2*time.Second)
	if st := leader.Snapshot(); st.CurrentTerm < 1 || st.LeaderID != leader.ID {
		t.Fatalf("单节点选主状态异常: %+v", st)
	}

	want := []string{"solo-1", "solo-2"}
	for i, cmd := range want {
		idx, _, ok := leader.Start(cmd)
		if !ok || idx != i+1 {
			t.Fatalf("单节点 Start(%q) = (idx=%d, ok=%v), want (%d, true)", cmd, idx, ok, i+1)
		}
	}

	msgs := collectApply(t, leader, len(want), 2*time.Second)
	for i, cmd := range want {
		if msgs[i].Index != i+1 || msgs[i].Command != cmd {
			t.Fatalf("单节点应用第 %d 条 = %+v, want index=%d cmd=%s", i+1, msgs[i], i+1, cmd)
		}
	}
}

// 验证快速回退的防御性边界：即使手工构造出冲突任期出现在 prevIndex 之后的日志，
// NextIndex 也必须严格递减并最终追平，绝不会向前跳造成死循环。
func TestFastRollbackStrictlyDecreasesNextIndex(t *testing.T) {
	net := NewNetwork()
	leader := NewNode(1, []int{2}, net)
	follower := NewNode(2, []int{1}, net)
	defer leader.Stop()
	defer follower.Stop()
	net.AddNode(leader)
	net.AddNode(follower)

	leader.CurrentTerm = 3
	leader.Log = []LogEntry{
		{Term: 0},
		{Term: 1, Command: "a"},
		{Term: 2, Command: "b"},
		{Term: 2, Command: "c"},
	}
	follower.CurrentTerm = 2
	follower.Log = []LogEntry{
		{Term: 0},
		{Term: 2, Command: "stale"},
	}

	leader.mu.Lock()
	leader.becomeLeaderLocked()
	leader.NextIndex[2] = 2 // 故意令 prevIndex=1，使 Follower 在下标 1 返回 ConflictTerm=2
	leader.mu.Unlock()

	leader.sendAppendEntries(3)

	waitUntil(t, 2*time.Second, func() bool {
		return sameLog(logOf(follower), logOf(leader))
	})
}
