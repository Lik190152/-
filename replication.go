package main

type LogEntry struct {
	Term    int
	Command string
}

// Start 只有 Leader接受；返回下标、任期、是否 Leader
func (n *Node) Start(command string) (index, term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Role != Leader {
		return -1, n.CurrentTerm, false
	}
	n.Log = append(n.Log, LogEntry{Term: n.CurrentTerm, Command: command})
	return len(n.Log) - 1, n.CurrentTerm, true
}

// HandleAppendEntries 从 raft.go 挪过来，加一致性检查
// 节点处理 AppendEntries RPC 的逻辑（接收方调用）
// 第 6 课开始写日志复制时，可以连同复制逻辑一起拆到 replication.go。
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

	// 任期合法：Leader 还活着，Candidate 同任期也要退位
	n.Role = Follower
	n.resetTimeLocked()

	// 一致性检查：PrevLogIndex 越界，或者那个位置的任期对不上，拒绝
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(n.Log) ||
		n.Log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return &AppendEntriesReply{Term: n.CurrentTerm}
	}

	// 第 6 课的简单做法：砍掉 PrevLogIndex 之后的内容，再接上新日志。
	// 第 7 课会改成逐条比对，避免乱序请求删掉已提交的日志。
	n.Log = n.Log[:args.PrevLogIndex+1]
	n.Log = append(n.Log, args.Entries...)

	return &AppendEntriesReply{Term: n.CurrentTerm, Success: true}
}

func (n *Node) SendAppendEntries(term int) {
	n.mu.Lock()
	if n.Role != Leader || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}
	//下标0为哨兵
	prevIndex := 0
	PrevTerm := n.Log[0].Term
	entries := append([]LogEntry(nil), n.Log[1:]...)
	n.mu.Unlock()

	args := &AppendEntriesArgs{
		Term:         term,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  PrevTerm,
		Entries:      entries,
	}

	for _, peer := range n.peers {
		go func(peer int) {
			reply, err := n.net.SendAppendEntries(n.ID, peer, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.CurrentTerm {
				n.CurrentTerm = reply.Term
				n.Role = Follower
				n.VotedFor = -1
				n.resetTimeLocked()
			}
		}(peer)
	}
}
