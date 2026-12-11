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
	mu      sync.RWMutex
	nodes   map[int]*Node
	offline map[int]bool
}

// NewNetwork 创建一个空的模拟网络。
func NewNetwork() *Network {
	return &Network{
		nodes:   make(map[int]*Node),
		offline: make(map[int]bool),
	}
}

// 添加节点到网络
func (net *Network) AddNode(node *Node) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.nodes[node.ID] = node
}

// 切换节点在线状态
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

// deliver 模拟一次投递：检查两端可达，然后随机延迟。
func (net *Network) deliver(from, to int) error {
	if err := net.checkReachable(from, to); err != nil {
		return err
	}
	randomDelay()
	// RPC 是往返的，延迟期间可能被拔线，所以投递前再查一次。
	// 想模拟"已发出的消息不受断线影响"，删掉这一行即可。
	return net.checkReachable(from, to)
}

// checkReachable 检查发送方和接收方都存在且在线。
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

// 模拟网络延迟 1~10 毫秒
func randomDelay() {
	delay := rand.Intn(10) + 1
	time.Sleep(time.Duration(delay) * time.Millisecond)
}
