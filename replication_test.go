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

	logs := logOf(n)
	if len(logs) != 1 || logs[0].Term != 0 || logs[0].Command != "" {
		t.Fatalf("初始日志 = %+v, want [{Term:0 Command:\"\"}]", logs)
	}
}

// 任务 6 第 2 条：Follower 不能接受 Start。
func TestStartRejectedOnFollower(t *testing.T) {
	n := NewNode(1, nil, nil)
	before := logOf(n)

	idx, term, isLeader := n.Start("x=1")
	if isLeader || idx != -1 {
		t.Fatalf("Follower 上 Start = (index=%d, leader=%v), want (-1, false)", idx, isLeader)
	}
	if term != 1 {
		t.Fatalf("Follower 上 Start 返回任期 = %d, want 1", term)
	}
	if after := logOf(n); !sameLog(after, before) {
		t.Fatalf("Follower 拒绝后日志被修改: %+v -> %+v", before, after)
	}
}

// 任务 6 第 2 条：Leader 追加日志，返回下标、任期、true。
func TestStartAppendsOnLeader(t *testing.T) {
	n := NewNode(1, nil, nil)
	n.Role = Leader // 测试里没有并发，直接设置角色

	idx, term, isLeader := n.Start("x=1")
	if !isLeader || idx != 1 || term != 1 {
		t.Fatalf("Start = (index=%d, term=%d, leader=%v), want (1, 1, true)", idx, term, isLeader)
	}

	want := []LogEntry{{Term: 0}, {Term: 1, Command: "x=1"}}
	if got := logOf(n); !sameLog(got, want) {
		t.Fatalf("日志 = %+v, want %+v", got, want)
	}
}

// 任务 6 第 3、4 条：PrevLogIndex/PrevLogTerm 匹配时追加新日志。
func TestHandleAppendEntriesAppendsMatching(t *testing.T) {
	n := NewNode(1, nil, nil)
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

// 任务 6 第 4 条：简单做法会砍掉 PrevLogIndex 之后的旧内容再接上新日志。
func TestHandleAppendEntriesReplacesTail(t *testing.T) {
	n := NewNode(1, nil, nil)
	n.Log = []LogEntry{{Term: 0}, {Term: 1, Command: "a"}, {Term: 2, Command: "old"}}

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
