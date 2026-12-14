package main

import (
	"testing"
	"time"
)

// 第 9 课规则一：候选人日志至少和投票者一样新，才可能拿到票。
func TestHandleRequestVoteUsesLogFreshness(t *testing.T) {
	voterLog := []LogEntry{{Term: 0}, {Term: 3, Command: "a"}, {Term: 3, Command: "b"}}

	cases := []struct {
		name      string
		lastIndex int
		lastTerm  int
		want      bool
	}{
		{"日志任期更旧", 5, 2, false},
		{"同任期但更短", 1, 3, false},
		{"同任期一样长", 2, 3, true},
		{"同任期更长", 3, 3, true},
		{"任期更新", 1, 4, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := NewNode(1, nil, nil)
			defer n.Stop()
			n.Log = append([]LogEntry(nil), voterLog...)

			reply := n.HandleRequestVote(&RequestVoteArgs{
				Term:         4,
				CandidateID:  2,
				LastLogIndex: tc.lastIndex,
				LastLogTerm:  tc.lastTerm,
			})
			if reply.VoteGranted != tc.want {
				t.Fatalf("VoteGranted = %v, want %v", reply.VoteGranted, tc.want)
			}
		})
	}
}

// 第 9 课场景一：日志落后的节点即使任期更高，也不能当选。
func TestStaleNodeCannotWinElection(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	waitUntil(t, 2*time.Second, func() bool { return len(c.leaders()) == 1 })

	oldLeader := c.leaders()[0]

	var stale, other *Node
	for _, n := range c.nodes {
		if n.ID == oldLeader.ID {
			continue
		}
		if stale == nil {
			stale = n
		} else {
			other = n
		}
	}
	if stale == nil || other == nil {
		t.Fatal("没有找到两个 Follower")
	}

	// 让落后节点离线；停掉它的 ticker，避免离线期间任期乱涨干扰本测试
	stale.Stop()
	c.net.SetNodeOnline(stale.ID, false)

	// 旧 Leader 写入并确认提交：此时在线的是 oldLeader 和 other，仍有多数派
	idx, _, ok := oldLeader.Start("x=1")
	if !ok {
		t.Fatal("旧 Leader Start 失败")
	}
	waitUntil(t, 2*time.Second, func() bool {
		return oldLeader.Snapshot().CommitIndex >= idx
	})

	// 干掉旧 Leader
	oldLeader.Stop()
	c.net.SetNodeOnline(oldLeader.ID, false)

	// 让落后节点回来，并手动用一个很高的任期发起选举。
	// 它的日志比 other 旧，other 必须拒绝投票。
	c.net.SetNodeOnline(stale.ID, true)

	stale.mu.Lock()
	stale.CurrentTerm = 100
	stale.Role = Candidate
	stale.VotedFor = stale.ID
	stale.mu.Unlock()
	go stale.startElection(100)

	// other 日志更新，能从 stale 拿到票；它自己一票 + stale 一票就是多数派
	waitUntil(t, 4*time.Second, func() bool {
		ls := c.leaders()
		return len(ls) == 1 && ls[0].ID != stale.ID
	})

	leader := c.leaders()[0]
	if leader.ID == stale.ID {
		t.Fatal("日志落后的节点不应该当选")
	}

	// 数据没有丢，并且落后节点最终会补齐
	waitUntil(t, 3*time.Second, func() bool {
		return sameLog(logOf(stale), logOf(leader))
	})
	logs := logOf(leader)
	if len(logs) < 2 || logs[1].Command != "x=1" {
		t.Fatalf("Leader 日志 = %+v, 已提交的 x=1 丢失", logs)
	}
}
