package main

// LogEntry 表示 Raft 日志中的一条记录。
type LogEntry struct {
	Term    int
	Command string
}

// lastLogIndexLocked 返回最后一条日志的下标；调用方必须持有 n.mu。
func (n *Node) lastLogIndexLocked() int {
	return len(n.Log) - 1
}

// lastLogTermLocked 返回最后一条日志的任期；调用方必须持有 n.mu。
func (n *Node) lastLogTermLocked() int {
	return n.Log[len(n.Log)-1].Term
}

// Start 接收客户端命令；只有 Leader 会追加日志并返回下标、任期和 true。
func (n *Node) Start(command string) (index, term int, isLeader bool) {
	n.mu.Lock()
	if n.Role != Leader {
		term = n.CurrentTerm
		n.mu.Unlock()
		return -1, term, false
	}
	n.Log = append(n.Log, LogEntry{Term: n.CurrentTerm, Command: command})
	n.persistLocked()
	if n.MatchIndex == nil {
		n.MatchIndex = make(map[int]int)
	}
	index = len(n.Log) - 1
	term = n.CurrentTerm
	n.MatchIndex[n.ID] = index
	// 单节点集群写入后即可推进提交；多节点时 count=1 不会误提交
	n.advanceCommitLocked()
	hasNet := n.net != nil && len(n.peers) > 0
	n.mu.Unlock()

	// 锁外立刻触发一轮复制，不必干等下一个 100ms 心跳周期
	if hasNet {
		go n.sendAppendEntries(term)
	}
	return index, term, true
}

// HandleAppendEntries 处理来自 Leader 的 AppendEntries RPC（心跳与日志复制）。
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	dirty := false
	defer func() {
		if dirty {
			n.persistLocked()
		}
	}()

	if args.Term < n.CurrentTerm {
		return &AppendEntriesReply{Term: n.CurrentTerm} // 过期 Leader，拒绝
	}

	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.VotedFor = -1
		dirty = true
	}

	// 任期合法：Leader 还活着，Candidate 同任期也要退位，并记录当前 LeaderID
	n.Role = Follower
	n.LeaderID = args.LeaderID
	n.resetTimeLocked()

	// 一致性检查：PrevLogIndex 越界或任期对不上时拒绝，并带上快速回退提示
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

	// 逐条比对：任期相同就跳过，遇到冲突才截断，避免乱序请求删掉已有日志。
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i

		if idx < len(n.Log) {
			if n.Log[idx].Term == entry.Term {
				continue
			}
			n.Log = n.Log[:idx] // 从这里开始冲突，截断
			dirty = true
		}

		n.Log = append(n.Log, args.Entries[i:]...)
		dirty = true
		break
	}

	// Follower 通过 LeaderCommit 更新自己的提交位置，但不能超过本次确认一致的最后一条。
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

// sendAppendEntries 以当前 Leader 身份，向所有 peer 并发发送 AppendEntries。
func (n *Node) sendAppendEntries(term int) {
	n.mu.Lock()
	if n.Role != Leader || n.CurrentTerm != term || n.net == nil {
		n.mu.Unlock()
		return
	}
	peers := append([]int(nil), n.peers...)
	n.mu.Unlock()

	for _, peer := range peers {
		go n.sendAppendEntriesToPeer(peer, term)
	}
}

// sendAppendEntriesToPeer 向单个 peer 发送 AppendEntries；若因日志不一致失败，
// 按快速回退提示严格递减 NextIndex 并立即异步重试。
func (n *Node) sendAppendEntriesToPeer(peer, term int) {
	select {
	case <-n.stopCh:
		return
	default:
	}

	n.mu.Lock()
	if n.Role != Leader || n.CurrentTerm != term || n.net == nil {
		n.mu.Unlock()
		return
	}

	last := len(n.Log) - 1
	next := n.NextIndex[peer]
	if next < 1 {
		next = 1
	}
	if next > last+1 {
		next = last + 1
	}

	prevIndex := next - 1
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.ID,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  n.Log[prevIndex].Term,
		Entries:      append([]LogEntry(nil), n.Log[next:]...), // 必须拷贝
		LeaderCommit: n.CommitIndex,
	}
	leaderID := n.ID
	net := n.net
	n.mu.Unlock()

	reply, err := net.SendAppendEntries(leaderID, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()

	// 铁律：回复里任期更大，立刻退位
	if reply.Term > n.CurrentTerm {
		n.stepDownLocked(reply.Term, true)
		n.mu.Unlock()
		return
	}

	// 过期回复：已经不再是这个任期的 Leader
	if n.Role != Leader || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}

	if reply.Success {
		// Q7-3：确认到本次 PrevLogIndex + 携带的日志条数
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > n.MatchIndex[peer] {
			n.MatchIndex[peer] = newMatch
		}
		n.NextIndex[peer] = n.MatchIndex[peer] + 1
		n.advanceCommitLocked()
		n.mu.Unlock()
		return
	}

	// 日志不一致：用 next 守卫避免重复失败回复连减，按快速回退提示跳过整段冲突任期
	retry := false
	if n.NextIndex[peer] == prevIndex+1 && prevIndex > 0 {
		newNext := prevIndex // 保底至少回退 1 格
		if reply.ConflictIndex > 0 {
			newNext = reply.ConflictIndex
			if reply.ConflictTerm > 0 {
				// 仅在 prevIndex 之前查找冲突任期，保证 newNext 严格小于 prevIndex+1
				start := prevIndex - 1
				if start >= len(n.Log) {
					start = len(n.Log) - 1
				}
				for i := start; i >= 1; i-- {
					if n.Log[i].Term == reply.ConflictTerm {
						newNext = i + 1
						break
					}
				}
			}
		}
		if newNext > prevIndex {
			newNext = prevIndex
		}
		if newNext < 1 {
			newNext = 1
		}
		if newNext < n.NextIndex[peer] {
			n.NextIndex[peer] = newNext
			retry = true
		}
	}
	n.mu.Unlock()

	if retry {
		go n.sendAppendEntriesToPeer(peer, term)
	}
}
