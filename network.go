package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// ==========================================
// 模拟网络
// ==========================================

// Network 保存节点注册表和可达性，并负责投递 RPC。
type Network struct {
	mu       sync.RWMutex
	nodes    map[int]*Node
	offline  map[int]bool
	group    map[int]int   // 分区编号：只有同组的节点才能互相通信
	dropRate float64       // 丢包率，0 表示不丢包
	minDelay time.Duration // 最小网络延迟
	maxDelay time.Duration // 最大网络延迟
}

// NewNetwork 创建一个空的模拟网络。
func NewNetwork() *Network {
	return &Network{
		nodes:    make(map[int]*Node),
		offline:  make(map[int]bool),
		group:    make(map[int]int),
		minDelay: time.Millisecond,
		maxDelay: 10 * time.Millisecond,
	}
}

// AddNode 将节点注册到模拟网络中。
func (net *Network) AddNode(node *Node) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.nodes[node.ID] = node
}

// SetNodeOnline 切换指定节点的在线状态。
func (net *Network) SetNodeOnline(id int, online bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	if _, ok := net.nodes[id]; !ok {
		return
	}
	if online {
		delete(net.offline, id)
	} else {
		net.offline[id] = true
	}
}

// IsOnline 判断节点是否存在且当前可达。
func (net *Network) IsOnline(id int) bool {
	net.mu.RLock()
	defer net.mu.RUnlock()
	_, ok := net.nodes[id]
	return ok && !net.offline[id]
}

// SetFaults 设置丢包率和网络延迟范围。传 0 丢包率表示不丢包。
func (net *Network) SetFaults(dropRate float64, minDelay, maxDelay time.Duration) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.dropRate = dropRate
	net.minDelay = minDelay
	net.maxDelay = maxDelay
}

// SetGroup 把节点放进指定分区。只有同组节点才能互相通信，0 是默认组。
func (net *Network) SetGroup(id, group int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	if _, ok := net.nodes[id]; !ok {
		return
	}
	net.group[id] = group
}

// ClearPartition 取消所有分区，所有节点恢复到同一个组。
func (net *Network) ClearPartition() {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.group = make(map[int]int)
}

// deliver 模拟一次投递：检查可达性、随机延迟，并按丢包率决定是否丢掉。
func (net *Network) deliver(from, to int) error {
	if err := net.checkReachable(from, to); err != nil {
		return err
	}

	net.mu.RLock()
	minDelay, maxDelay := net.minDelay, net.maxDelay
	dropRate := net.dropRate
	net.mu.RUnlock()

	delay := minDelay
	if maxDelay > minDelay {
		delay += time.Duration(rand.Int63n(int64(maxDelay - minDelay)))
	}
	time.Sleep(delay)

	if dropRate > 0 && rand.Float64() < dropRate {
		return fmt.Errorf("packet dropped: %d -> %d", from, to)
	}

	// RPC 是往返的，延迟期间网络可能发生变化，所以投递前再查一次。
	return net.checkReachable(from, to)
}

// checkReachable 检查发送方和接收方都存在、在线，并且在同一个分区。
func (net *Network) checkReachable(from, to int) error {
	net.mu.RLock()
	defer net.mu.RUnlock()
	_, fromOK := net.nodes[from]
	_, toOK := net.nodes[to]
	if !fromOK || !toOK {
		return fmt.Errorf("node %d or %d not found", from, to)
	}
	if net.offline[from] || net.offline[to] {
		return fmt.Errorf("network unreachable: %d -> %d", from, to)
	}
	if net.group[from] != net.group[to] {
		return fmt.Errorf("network partition: %d -/-> %d", from, to)
	}
	return nil
}

// SendRequestVote 模拟一次 RequestVote 投递；双方不可达时返回错误。
func (net *Network) SendRequestVote(from, to int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	if err := net.deliver(from, to); err != nil {
		return nil, err
	}
	net.mu.RLock()
	receiver := net.nodes[to]
	net.mu.RUnlock()
	return receiver.HandleRequestVote(args), nil // 锁已释放，再进节点锁
}

// SendAppendEntries 模拟一次 AppendEntries 投递；双方不可达时返回错误。
func (net *Network) SendAppendEntries(from, to int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if err := net.deliver(from, to); err != nil {
		return nil, err
	}
	net.mu.RLock()
	receiver := net.nodes[to]
	net.mu.RUnlock()
	return receiver.HandleAppendEntries(args), nil // 锁已释放，再进节点锁
}
