package main

import (
	"testing"
	"time"
)

// logOf 复制一份节点的日志，避免测试直接读共享切片。
func logOf(n *Node) []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]LogEntry(nil), n.Log...)
}

// sameLog 判断两个日志内容是否完全一致。
func sameLog(a, b []LogEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// 任务 6 第 1 条：下标 0 必须有占位条目。
func TestNewNodeInitializesLog(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()

	logs := logOf(n)
	if len(logs) != 1 || logs[0].Term != 0 || logs[0].Command != "" {
		t.Fatalf("初始日志 = %+v, want [{Term:0 Command:\"\"}]", logs)
	}
}

// 任务 6 第 2 条：Follower 不能接受 Start。
func TestStartRejectedOnFollower(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	before := logOf(n)

	idx, term, isLeader := n.Start("x=1")
	if isLeader || idx != -1 {
		t.Fatalf("Follower 上 Start = (index=%d, leader=%v), want (-1, false)", idx, isLeader)
	}
	if term != 0 {
		t.Fatalf("Follower 上 Start 返回任期 = %d, want 0", term)
	}
	if after := logOf(n); !sameLog(after, before) {
		t.Fatalf("Follower 拒绝后日志被修改: %+v -> %+v", before, after)
	}
}

// 任务 6 第 2 条：Leader 追加日志，返回下标、任期、true。
func TestStartAppendsOnLeader(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.CurrentTerm = 1
	n.Role = Leader // 测试里没有并发，直接设置角色

	idx, term, isLeader := n.Start("x=1")
	if !isLeader || idx != 1 || term != 1 {
		t.Fatalf("Start = (index=%d, term=%d, leader=%v), want (1, 1, true)", idx, term, isLeader)
	}

	want := []LogEntry{{Term: 0}, {Term: 1, Command: "x=1"}}
	if got := logOf(n); !sameLog(got, want) {
		t.Fatalf("日志 = %+v, want %+v", got, want)
	}
	if match := n.MatchIndex[n.ID]; match != 1 {
		t.Fatalf("自己的 matchIndex = %d, want 1", match)
	}
}

// 任务 6 第 3、4 条：PrevLogIndex/PrevLogTerm 匹配时追加新日志。
func TestHandleAppendEntriesAppendsMatching(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}}

	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         1,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      []LogEntry{{Term: 2, Command: "b"}},
	})
	if !reply.Success {
		t.Fatalf("reply = %+v, want Success=true", reply)
	}

	want := []LogEntry{{Term: 0}, {Term: 1, Command: "a"}, {Term: 2, Command: "b"}}
	if got := logOf(n); !sameLog(got, want) {
		t.Fatalf("日志 = %+v, want %+v", got, want)
	}
}

// 任务 7：同一位置任期不同才算冲突，冲突点之后才截断。
func TestHandleAppendEntriesReplacesTail(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}, {Term: 1, Command: "old"}}

	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         2,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      []LogEntry{{Term: 2, Command: "new"}},
	})
	if !reply.Success {
		t.Fatalf("reply = %+v, want Success=true", reply)
	}

	want := []LogEntry{{Term: 0}, {Term: 1, Command: "a"}, {Term: 2, Command: "new"}}
	if got := logOf(n); !sameLog(got, want) {
		t.Fatalf("日志 = %+v, want %+v", got, want)
	}
}

// 任务 6 第 4 条：PrevLogTerm 对不上时拒绝，且不改日志。
func TestHandleAppendEntriesRejectsTermMismatch(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}}
	before := logOf(n)

	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         1,
		PrevLogIndex: 1,
		PrevLogTerm:  2,
		Entries:      []LogEntry{{Term: 2, Command: "b"}},
	})
	if reply.Success {
		t.Fatalf("reply = %+v, want Success=false", reply)
	}
	if got := logOf(n); !sameLog(got, before) {
		t.Fatalf("一致性检查失败后日志被修改: %+v -> %+v", before, got)
	}
}

// 任务 6 第 4 条：PrevLogIndex 超出日志长度时拒绝。
func TestHandleAppendEntriesRejectsMissingPrev(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}}
	before := logOf(n)

	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         1,
		PrevLogIndex: 5,
		PrevLogTerm:  1,
	})
	if reply.Success {
		t.Fatalf("reply = %+v, want Success=false", reply)
	}
	if got := logOf(n); !sameLog(got, before) {
		t.Fatalf("拒绝后日志被修改: %+v -> %+v", before, got)
	}
}

// 任务 6 第 4 条（Q6-2）：空的心跳也要做一致性检查，匹配时成功且不改日志。
func TestHandleAppendEntriesEmptyHeartbeat(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}}
	before := logOf(n)

	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         1,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
	})
	if !reply.Success {
		t.Fatalf("reply = %+v, want Success=true", reply)
	}
	if got := logOf(n); !sameLog(got, before) {
		t.Fatalf("心跳后日志被修改: %+v -> %+v", before, got)
	}
}

// 任务 6 验收：Leader 提交 3 条命令，三个节点最终日志一致。
func TestLogReplication(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })

	leader := c.leaders()[0]
	commands := []string{"x=1", "y=2", "z=3"}

	for i, cmd := range commands {
		idx, _, isLeader := leader.Start(cmd)
		if !isLeader {
			t.Fatalf("Start(%q) 时节点 %d 已经不是 Leader", cmd, leader.ID)
		}
		if idx != i+1 {
			t.Fatalf("第 %d 条日志下标 = %d, want %d", i+1, idx, i+1)
		}
	}

	waitUntil(t, 2*time.Second, func() bool {
		want := logOf(leader)
		for _, n := range c.nodes {
			if !sameLog(logOf(n), want) {
				return false
			}
		}
		return true
	})
}

// 任务 7：当选时初始化 nextIndex/matchIndex。
func TestBecomeLeaderInitializesIndexes(t *testing.T) {
	n := NewNode(1, []int{2, 3}, nil)
	defer n.Stop()
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}, {Term: 2, Command: "b"}}

	n.mu.Lock()
	n.becomeLeaderLocked()
	n.mu.Unlock()

	if n.Role != Leader {
		t.Fatalf("角色 = %s, want Leader", n.Role)
	}
	if n.MatchIndex[1] != 2 {
		t.Fatalf("自己的 matchIndex = %d, want 2", n.MatchIndex[1])
	}
	for _, peer := range []int{2, 3} {
		if n.NextIndex[peer] != 3 {
			t.Fatalf("peer %d nextIndex = %d, want 3", peer, n.NextIndex[peer])
		}
		if n.MatchIndex[peer] != 0 {
			t.Fatalf("peer %d matchIndex = %d, want 0", peer, n.MatchIndex[peer])
		}
	}
}

// 任务 7：Leader 从 nextIndex 开始发；失败回退，追平后更新 matchIndex。
func TestSendAppendEntriesBacktracks(t *testing.T) {
	net := NewNetwork()
	leader := NewNode(1, []int{2}, net)
	follower := NewNode(2, []int{1}, net)
	defer leader.Stop()
	defer follower.Stop()
	net.AddNode(leader)
	net.AddNode(follower)

	leader.CurrentTerm = 1
	leader.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}, {Term: 1, Command: "b"}}
	leader.mu.Lock()
	leader.becomeLeaderLocked()
	leader.mu.Unlock()

	// nextIndex 初始为 3（最后下标 + 1），Follower 只有哨兵：
	// 3 -> 2 -> 1，退到 1 才能补上全部日志。
	for i := 0; i < 5; i++ {
		leader.sendAppendEntries(1)
		time.Sleep(50 * time.Millisecond) // 等这一轮回复处理完，避免请求重叠
	}

	if got, want := logOf(follower), logOf(leader); !sameLog(got, want) {
		t.Fatalf("Follower 日志 = %+v, want %+v", got, want)
	}

	leader.mu.Lock()
	defer leader.mu.Unlock()
	if leader.NextIndex[2] != 3 {
		t.Fatalf("nextIndex = %d, want 3", leader.NextIndex[2])
	}
	if leader.MatchIndex[2] != 2 {
		t.Fatalf("matchIndex = %d, want 2", leader.MatchIndex[2])
	}
}

// 任务 7（Q7-2）：旧请求晚到时，不能删掉已经追加的新日志。
func TestHandleAppendEntriesKeepsNewerTail(t *testing.T) {
	n := NewNode(1, nil, nil)
	defer n.Stop()
	n.Log = []LogEntry{
		{Term: 0},
		{Term: 1, Command: "a"},
		{Term: 1, Command: "b"},
		{Term: 2, Command: "c"},
		{Term: 2, Command: "d"},
	}
	before := logOf(n)

	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         2,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{Term: 1, Command: "b"},
			{Term: 2, Command: "c"},
		},
	})
	if !reply.Success {
		t.Fatalf("reply = %+v, want Success=true", reply)
	}
	if got := logOf(n); !sameLog(got, before) {
		t.Fatalf("旧请求删掉了新日志: %+v -> %+v", before, got)
	}
}

// 任务 7 验收：断开的 Follower 恢复后要能补齐日志。
func TestFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool {
		ls := c.leaders()
		if len(ls) != 1 {
			return false
		}
		for _, n := range c.nodes {
			if n.ID != ls[0].ID && n.Snapshot().Role == Follower {
				return true
			}
		}
		return false
	})

	ls := c.leaders()
	if len(ls) != 1 {
		t.Fatalf("Leader 数量 = %d, want 1", len(ls))
	}
	leader := ls[0]

	var follower *Node
	for _, n := range c.nodes {
		if n.ID != leader.ID && n.Snapshot().Role == Follower {
			follower = n
			break
		}
	}
	if follower == nil {
		t.Fatal("找不到 Follower")
	}

	// 停止它的计时器，模拟进程挂掉，避免离线期间任期不断增长（那是第 9 课/PreVote 的话题）
	follower.Stop()
	c.net.SetNodeOnline(follower.ID, false)

	for _, cmd := range []string{"c1", "c2", "c3", "c4", "c5"} {
		if _, _, ok := leader.Start(cmd); !ok {
			t.Fatalf("Start(%q) 失败，Leader 已经变了", cmd)
		}
	}

	c.net.SetNodeOnline(follower.ID, true)
	waitUntil(t, 2*time.Second, func() bool {
		return sameLog(logOf(follower), logOf(leader))
	})
}

// 任务 7 验收：旧 Leader 上没复制出去的脏日志，恢复后要被新 Leader 覆盖。
func TestOldLeaderLogsAreDiscarded(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })

	old := c.leaders()[0]
	c.net.SetNodeOnline(old.ID, false)

	for _, cmd := range []string{"old1", "old2", "old3"} {
		if _, _, ok := old.Start(cmd); !ok {
			t.Fatalf("旧 Leader 上 Start(%q) 失败", cmd)
		}
	}

	waitUntil(t, 2*time.Second, func() bool {
		ls := c.leaders()
		return len(ls) == 1 && ls[0].ID != old.ID
	})
	newLeader := c.leaders()[0]

	for _, cmd := range []string{"new1", "new2"} {
		if _, _, ok := newLeader.Start(cmd); !ok {
			t.Fatalf("新 Leader 上 Start(%q) 失败", cmd)
		}
	}

	c.net.SetNodeOnline(old.ID, true)

	waitUntil(t, 2*time.Second, func() bool {
		want := logOf(newLeader)
		for _, n := range c.nodes {
			if !sameLog(logOf(n), want) {
				return false
			}
		}
		return true
	})

	got := logOf(old)
	if len(got) != 3 || got[1].Command != "new1" || got[2].Command != "new2" {
		t.Fatalf("旧 Leader 日志 = %+v, want 两条新日志 new1/new2", got)
	}
}

// 优化验证：快速回退一次跳过整段冲突任期，两轮 RPC 即可追平。
func TestFastRollbackSkipsConflictTerm(t *testing.T) {
	net := NewNetwork()
	leader := NewNode(1, []int{2}, net)
	follower := NewNode(2, []int{1}, net)
	defer leader.Stop()
	defer follower.Stop()
	net.AddNode(leader)
	net.AddNode(follower)

	leader.CurrentTerm = 4
	leader.Log = []LogEntry{
		{Term: 0},
		{Term: 1, Command: "a"},
		{Term: 4, Command: "x1"},
		{Term: 4, Command: "x2"},
		{Term: 4, Command: "x3"},
		{Term: 4, Command: "x4"},
	}
	follower.CurrentTerm = 3
	follower.Log = []LogEntry{
		{Term: 0},
		{Term: 1, Command: "a"},
		{Term: 2, Command: "dirty1"},
		{Term: 2, Command: "dirty2"},
		{Term: 2, Command: "dirty3"},
		{Term: 2, Command: "dirty4"},
	}

	leader.mu.Lock()
	leader.becomeLeaderLocked()
	leader.mu.Unlock()

	// 先验证 Follower 对冲突点返回精确的 ConflictTerm/ConflictIndex 提示
	probe := follower.HandleAppendEntries(&AppendEntriesArgs{
		Term:         4,
		LeaderID:     1,
		PrevLogIndex: 5,
		PrevLogTerm:  4,
	})
	if probe.Success || probe.ConflictTerm != 2 || probe.ConflictIndex != 2 {
		t.Fatalf("冲突提示 = %+v, want Success=false ConflictTerm=2 ConflictIndex=2", probe)
	}

	// 触发一次发送：第 1 轮回退到 nextIndex=2 后自动立即重试，2 轮 RPC 内追平
	leader.sendAppendEntries(4)
	waitUntil(t, 1*time.Second, func() bool {
		return sameLog(logOf(follower), logOf(leader))
	})

	leader.mu.Lock()
	gotNext, gotMatch := leader.NextIndex[2], leader.MatchIndex[2]
	leader.mu.Unlock()
	if gotNext != 6 || gotMatch != 5 {
		t.Fatalf("追平后 nextIndex=%d matchIndex=%d, want 6, 5", gotNext, gotMatch)
	}
}
