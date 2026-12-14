package main

import (
	"testing"
	"time"
)

// collectApply 从节点的 ApplyCh 读 count 条消息，超时则失败。
func collectApply(t *testing.T, n *Node, count int, timeout time.Duration) []ApplyMsg {
	t.Helper()

	msgs := make([]ApplyMsg, 0, count)
	deadline := time.After(timeout)
	for len(msgs) < count {
		select {
		case msg := <-n.ApplyCh:
			msgs = append(msgs, msg)
		case <-deadline:
			t.Fatalf("节点 %d 只收到 %d 条应用消息, want %d", n.ID, len(msgs), count)
		}
	}
	return msgs
}

// 任务 8 验收：提交 3 条命令，三个节点按相同顺序应用。
func TestCommitAndApply(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })

	leader := c.leaders()[0]
	commands := []string{"x=1", "y=2", "z=3"}
	for _, cmd := range commands {
		if _, _, ok := leader.Start(cmd); !ok {
			t.Fatalf("Start(%q) 失败，Leader 已经变了", cmd)
		}
	}

	for _, n := range c.nodes {
		msgs := collectApply(t, n, len(commands), 2*time.Second)
		for i, msg := range msgs {
			if msg.Index != i+1 || msg.Command != commands[i] {
				t.Fatalf("节点 %d 第 %d 条应用 = %+v, want index=%d command=%s",
					n.ID, i+1, msg, i+1, commands[i])
			}
		}
	}
}

// 任务 8 验收：断开 2 台后写入不会提交；恢复一台后提交并应用。
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })

	leader := c.leaders()[0]
	var followers []*Node
	for _, n := range c.nodes {
		if n.ID != leader.ID {
			followers = append(followers, n)
		}
	}

	// 停掉它们的计时器，模拟进程挂掉，避免离线期间任期增长干扰本课测试
	for _, f := range followers {
		f.Stop()
		c.net.SetNodeOnline(f.ID, false)
	}

	idx, _, ok := leader.Start("x=1")
	if !ok {
		t.Fatal("少数派下 Leader Start 失败")
	}

	time.Sleep(500 * time.Millisecond)

	if st := leader.Snapshot(); st.CommitIndex >= idx {
		t.Fatalf("少数派下 commitIndex = %d, 不应该提交下标 %d", st.CommitIndex, idx)
	}
	select {
	case msg := <-leader.ApplyCh:
		t.Fatalf("少数派下不应该应用日志: %+v", msg)
	default:
	}

	// 恢复一台 Follower，凑够多数派
	c.net.SetNodeOnline(followers[0].ID, true)

	msgs := collectApply(t, leader, 1, 2*time.Second)
	if msgs[0].Index != idx || msgs[0].Command != "x=1" {
		t.Fatalf("应用消息 = %+v, want index=%d command=x=1", msgs[0], idx)
	}
}

// 第 9 课规则二：旧任期的日志不能单独靠多数派提交；当前任期日志提交后，前面的跟着提交。
func TestCommitOnlyCurrentTerm(t *testing.T) {
	n := NewNode(1, []int{2}, nil)
	defer n.Stop()

	n.CurrentTerm = 5
	n.Log = []LogEntry{{Term: 0}, {Term: 2, Command: "old1"}, {Term: 2, Command: "old2"}}

	n.mu.Lock()
	n.becomeLeaderLocked()
	n.MatchIndex[2] = 2
	n.advanceCommitLocked()
	commit := n.CommitIndex
	n.mu.Unlock()

	if commit != 0 {
		t.Fatalf("旧任期日志不应该单独提交: commitIndex = %d, want 0", commit)
	}

	n.mu.Lock()
	n.Log = append(n.Log, LogEntry{Term: 5, Command: "new"})
	n.MatchIndex[1] = 3
	n.MatchIndex[2] = 3
	n.advanceCommitLocked()
	commit = n.CommitIndex
	n.mu.Unlock()

	if commit != 3 {
		t.Fatalf("当前任期日志提交后 commitIndex = %d, want 3", commit)
	}
}
