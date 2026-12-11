package main

import (
	"fmt"
	"math/rand"
	"time"
)

const (
	// 选举超时下限/上限，重置时在两者之间随机。
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond

	// 选举检查周期，远小于选举超时下限。
	tickInterval = 10 * time.Millisecond

	// Leader 心跳间隔，远小于选举超时。
	heartbeatInterval = 100 * time.Millisecond
)

// randomElectionTimeout 返回 [electionTimeoutMin, electionTimeoutMax) 内的随机选举超时。
func randomElectionTimeout() time.Duration {
	span := int64(electionTimeoutMax - electionTimeoutMin)
	return electionTimeoutMin + time.Duration(rand.Int63n(span))
}

// ResetTimer 重置选举截止时间。
func (n *Node) ResetTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.resetTimeLocked()
}

// 调用方必须已持有 n.mu
func (n *Node) resetTimeLocked() {
	n.VoteDDL = time.Now().Add(randomElectionTimeout())
}

// 节点处理 RequestVote RPC 的逻辑（接收方调用）
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &RequestVoteReply{}

	if args.Term < n.CurrentTerm {
		reply.Term = n.CurrentTerm
		return reply // 过期的候选人，拒绝
	}
	// 如果对方任期更大，更新自己的任期并变成 Follower
	if args.Term > n.CurrentTerm {
		wasLeader := n.Role == Leader
		n.CurrentTerm = args.Term
		n.Role = Follower
		n.VotedFor = -1
		if wasLeader {
			// Leader 退位时重置计时器，避免即使后续不投票（第 9 课日志检查）也立刻超时发起选举
			n.resetTimeLocked()
		}
	}
	// 一个任期只投一票：没投过，或者已经投给同一个人
	if n.VotedFor == -1 || n.VotedFor == args.CandidateID {
		n.VotedFor = args.CandidateID
		n.resetTimeLocked()
		reply.VoteGranted = true
	}
	reply.Term = n.CurrentTerm
	return reply
}

// tick 检查是否超时；超时就把自己变成 Candidate，并返回当时的快照。
func (n *Node) tick() (NodeState, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Role == Leader || time.Now().Before(n.VoteDDL) {
		return NodeState{}, false
	}

	// 发起选举的四件事
	n.Role = Candidate
	n.CurrentTerm += 1
	n.VotedFor = n.ID
	n.resetTimeLocked()

	return n.stateLocked(), true
}

// ticker 每隔一小段时间检查一次选举超时。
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
				go n.startElection(st.CurrentTerm)
			}
		}
	}
}

// startElection 向所有 peer 并行拉票，拿到多数票就当选。
func (n *Node) startElection(term int) {
	// 1. 先确认自己还是这轮的 Candidate
	n.mu.Lock()
	if n.Role != Candidate || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	// 2. 并发拉票，自己那一票先算上
	votes := 1
	majority := (len(n.peers)+1)/2 + 1

	for _, peer := range n.peers {
		go func(peer int) {
			args := &RequestVoteArgs{Term: term, CandidateID: n.ID}
			reply, err := n.net.SendRequestVote(n.ID, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()

			// 1) 铁律：回复里任期更大，立刻退位
			if reply.Term > n.CurrentTerm {
				n.CurrentTerm = reply.Term
				n.Role = Follower
				n.VotedFor = -1
				n.resetTimeLocked()
				n.mu.Unlock()
				return
			}

			// 2) 过期回复：这轮选举已经作废
			if n.Role != Candidate || n.CurrentTerm != term || reply.Term != term {
				n.mu.Unlock()
				return
			}

			// 3) 计票
			if !reply.VoteGranted {
				n.mu.Unlock()
				return
			}
			votes++
			won := votes >= majority
			if won {
				n.Role = Leader
			}
			n.mu.Unlock()

			if won {
				//锁外启动心跳
				n.startHeartbeat(term)
			}
		}(peer)
	}
}

// ==========================================
// 当选后的心跳（任务 5 第 4 条）
// ==========================================

// startHeartbeat 当选后先立刻发一轮 AppendEntries（带上当前日志），之后每 100ms 发一次；
// 一旦自己不再是这个任期的 Leader 或节点被停止就退出。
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

	// 当选后立即发送一轮，抢在别人超时之前
	n.SendAppendEntries(term)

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
				return
			}
			n.SendAppendEntries(term)
		}
	}
}
