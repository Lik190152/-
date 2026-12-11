package main

import (
	"fmt"
	"time"
)

// main 启动 3 个节点，运行一段时间后打印选举结果。
func main() {
	net := NewNetwork()

	nodes := []*Node{
		NewNode(1, []int{2, 3}, net),
		NewNode(2, []int{1, 3}, net),
		NewNode(3, []int{1, 2}, net),
	}
	for _, n := range nodes {
		net.AddNode(n)
	}

	// 每个节点启动一个选举计时器协程
	for _, n := range nodes {
		go n.ticker()
	}

	time.Sleep(1500 * time.Millisecond)

	fmt.Println("--- 1.5 秒后 ---")
	for _, n := range nodes {
		term, isLeader := n.Status()
		fmt.Printf("[Node %d] term=%d leader=%v\n", n.ID, term, isLeader)
	}
}
