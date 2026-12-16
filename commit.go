package main

// ApplyMsg 是交给状态机执行的一条已提交日志。
type ApplyMsg struct {
	Index   int
	Term    int
	Command string
}

// advanceCommitLocked 用 matchIndex 的多数派推进 commitIndex（只直接提交当前任期的日志）。
// 调用方必须已持有 n.mu，并且自己是当前任期的 Leader。
func (n *Node) advanceCommitLocked() {
	last := len(n.Log) - 1
	clusterSize := len(n.peers) + 1

	for idx := last; idx > n.CommitIndex; idx-- {
		// 第 9 课：只提交当前任期的日志；旧任期的日志要等当前任期的一条日志提交后才跟着提交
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

// applier 等待提交通知，按顺序把新提交的日志交给状态机（事件驱动，无需定时轮询）。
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

// applyCommitted 把 (lastApplied, commitIndex] 之间的日志发送到 ApplyCh。
// 加锁时只拷贝日志，发送在锁外进行；每条成功送入 ApplyCh 后再更新 LastApplied。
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
	n.mu.Unlock()

	for _, msg := range msgs {
		select {
		case n.ApplyCh <- msg:
			n.mu.Lock()
			if msg.Index > n.LastApplied {
				n.LastApplied = msg.Index
			}
			n.mu.Unlock()
		case <-n.stopCh:
			return
		}
	}
}
