package main

import (
	"testing"
	"time"
)

// waitUntil 轮询等待条件成立，超时则让测试失败。
func waitUntil(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待 %v 后条件仍未满足", d)
}

// ---------- 测试用集群 ----------

// cluster 是一组共享同一个模拟网络的测试节点。
type cluster struct {
	net   *Network
	nodes []*Node
}

// newCluster 创建 n 个互相认识、全部在线的节点，并在测试结束时自动停止所有节点。
func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	net := NewNetwork()
	c := &cluster{net: net}
	for id := 1; id <= n; id++ {
		peers := make([]int, 0, n-1)
		for other := 1; other <= n; other++ {
			if other != id {
				peers = append(peers, other)
			}
		}
		node := NewNode(id, peers, net)
		c.nodes = append(c.nodes, node)
		net.AddNode(node)
	}
	t.Cleanup(c.stop)
	return c
}

// start 为每个节点启动选举计时器。
func (c *cluster) start() {
	for _, n := range c.nodes {
		go n.ticker()
	}
}

// stop 停止集群内所有节点的后台 goroutine。
func (c *cluster) stop() {
	for _, n := range c.nodes {
		n.Stop()
	}
}

// 只看在线节点里的 Leader
func (c *cluster) leaders() []*Node {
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

// ---------- 投票规则 ----------

func TestHandleRequestVoteUpdatesTerm(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()

	reply := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: 2})
	if reply.Term != 2 || !reply.VoteGranted {
		t.Fatalf("reply = %+v, want term 2 granted", reply)
	}

	st := n.Snapshot()
	if st.CurrentTerm != 2 || st.Role != Follower || st.VotedFor != 2 {
		t.Fatalf("state = %+v", st)
	}
}

func TestHandleRequestVoteGrantsOnlyOnce(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()

	if r := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: 2}); !r.VoteGranted {
		t.Fatal("首次请求应当投票")
	}
	if r := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: 3}); r.VoteGranted {
		t.Fatal("同一任期不能投给第二个候选人")
	}
	if r := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: 2}); !r.VoteGranted {
		t.Fatal("重复请求同一候选人应当幂等同意")
	}
}

func TestHandleRequestVoteRejectsLowerTerm(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2})

	reply := n.HandleRequestVote(&RequestVoteArgs{Term: 4, CandidateID: 3})
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("reply = %+v, want rejected with term 5", reply)
	}
}

// ---------- 网络 ----------

func TestSendRequestVoteOffline(t *testing.T) {
	net := NewNetwork()
	n1 := NewNode(1, nil, net)
	n2 := NewNode(2, nil, net)
	defer n1.Stop()
	defer n2.Stop()
	net.AddNode(n1)
	net.AddNode(n2)

	net.SetNodeOnline(2, false)
	if _, err := net.SendRequestVote(1, 2, &RequestVoteArgs{Term: 1, CandidateID: 1}); err == nil {
		t.Fatal("2 号离线时发送应当失败")
	}

	net.SetNodeOnline(2, true)
	if _, err := net.SendRequestVote(1, 2, &RequestVoteArgs{Term: 1, CandidateID: 1}); err != nil {
		t.Fatalf("2 号上线后发送应当成功: %v", err)
	}
}

func TestSendAppendEntriesOffline(t *testing.T) {
	net := NewNetwork()
	n1 := NewNode(1, nil, net)
	n2 := NewNode(2, nil, net)
	defer n1.Stop()
	defer n2.Stop()
	net.AddNode(n1)
	net.AddNode(n2)

	net.SetNodeOnline(2, false)
	if _, err := net.SendAppendEntries(1, 2, &AppendEntriesArgs{Term: 2}); err == nil {
		t.Fatal("2 号离线时发送应当失败")
	}

	net.SetNodeOnline(2, true)
	reply, err := net.SendAppendEntries(1, 2, &AppendEntriesArgs{Term: 2})
	if err != nil {
		t.Fatalf("2 号上线后发送应当成功: %v", err)
	}
	if reply.Term != 2 || n2.Snapshot().CurrentTerm != 2 {
		t.Fatalf("reply = %+v, state = %+v, want term 2", reply, n2.Snapshot())
	}
}

// ---------- 随机化 ----------

func TestRandomElectionTimeout(t *testing.T) {
	seen := make(map[time.Duration]bool, 100)
	for i := 0; i < 100; i++ {
		d := randomElectionTimeout()
		if d < electionTimeoutMin || d >= electionTimeoutMax {
			t.Fatalf("timeout = %v, 超出 [%v, %v)", d, electionTimeoutMin, electionTimeoutMax)
		}
		seen[d] = true
	}
	if len(seen) < 50 {
		t.Fatalf("100 次只出现 %d 个不同值，随机化可能失效", len(seen))
	}
}

// ---------- 选举验收 ----------

func TestElectionPicksOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.start()

	waitUntil(t, 2*time.Second, func() bool {
		return len(c.leaders()) == 1
	})

	time.Sleep(300 * time.Millisecond)
	if got := len(c.leaders()); got != 1 {
		t.Fatalf("Leader 数量 = %d, want 1", got)
	}
}

func TestTermStableAfterElection(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })

	leader := c.leaders()[0]
	term, _ := leader.Status()

	// 等待超过最大选举超时时间（600ms），确认心跳能稳住整个集群
	time.Sleep(1 * time.Second)

	term2, isLeader := leader.Status()
	if !isLeader || term2 != term {
		t.Fatalf("Leader 不稳定: term %d -> %d, isLeader=%v", term, term2, isLeader)
	}
	for _, n := range c.nodes {
		nt, _ := n.Status()
		if nt != term {
			t.Fatalf("节点 %d 任期 = %d, want %d", n.ID, nt, term)
		}
	}
}

func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })
	old := c.leaders()[0]
	oldTerm, _ := old.Status()

	c.net.SetNodeOnline(old.ID, false)

	waitUntil(t, 2*time.Second, func() bool {
		ls := c.leaders()
		return len(ls) == 1 && ls[0].ID != old.ID
	})

	newLeader := c.leaders()[0]
	newTerm, _ := newLeader.Status()
	if newTerm <= oldTerm {
		t.Fatalf("新 Leader 任期 = %d, 应当大于旧任期 %d", newTerm, oldTerm)
	}
}

func TestOldLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })
	old := c.leaders()[0]

	c.net.SetNodeOnline(old.ID, false)
	waitUntil(t, 2*time.Second, func() bool {
		ls := c.leaders()
		return len(ls) == 1 && ls[0].ID != old.ID
	})

	c.net.SetNodeOnline(old.ID, true)
	waitUntil(t, 2*time.Second, func() bool {
		_, isLeader := old.Status()
		return !isLeader
	})
	if got := len(c.leaders()); got != 1 {
		t.Fatalf("旧 Leader 恢复后集群 Leader 数量 = %d, want 1", got)
	}
}

func TestMinorityCannotElect(t *testing.T) {
	c := newCluster(t, 3)
	c.net.SetNodeOnline(2, false)
	c.net.SetNodeOnline(3, false)

	go c.nodes[0].ticker()

	time.Sleep(1500 * time.Millisecond)
	term, isLeader := c.nodes[0].Status()
	if isLeader {
		t.Fatal("只有 1 台在线，不应该选出 Leader")
	}
	if term <= 1 {
		t.Fatalf("孤立节点任期 = %d, 应当持续超时发起选举", term)
	}
}
