package main

import (
	"fmt"
	"time"
)

// main 启动 3 个节点，选出 Leader 后写入几条命令，观察提交和应用。
func main() {
	net := NewNetwork()

	nodes := []*Node{
		NewNode(1, []int{2, 3}, net),
		NewNode(2, []int{1, 3}, net),
		NewNode(3, []int{1, 2}, net),
	}
	for _, n := range nodes {
		net.AddNode(n)
		defer n.Stop()
	}

	// 每个节点接一个"状态机"消费者
	for _, n := range nodes {
		go func(n *Node) {
			for msg := range n.ApplyCh {
				fmt.Printf("[Node %d] 应用下标 %d: %s\n", n.ID, msg.Index, msg.Command)
			}
		}(n)
	}

	// 每个节点启动一个选举计时器协程
	for _, n := range nodes {
		go n.ticker()
	}

	time.Sleep(1500 * time.Millisecond)

	var leader *Node
	for _, n := range nodes {
		if _, isLeader := n.Status(); isLeader {
			leader = n
			break
		}
	}
	if leader == nil {
		fmt.Println("--- 1.5 秒后没有选出 Leader ---")
		return
	}

	fmt.Printf("--- Leader 是节点 %d ---\n", leader.ID)
	for _, cmd := range []string{"x=1", "y=2", "z=3"} {
		idx, term, ok := leader.Start(cmd)
		fmt.Printf("Start(%s): index=%d term=%d leader=%v\n", cmd, idx, term, ok)
	}

	time.Sleep(800 * time.Millisecond)

	fmt.Println("--- 最终状态 ---")
	for _, n := range nodes {
		st := n.Snapshot()
		fmt.Printf("[Node %d] term=%d role=%s leader=%d commit=%d applied=%d\n",
			st.ID, st.CurrentTerm, st.Role, st.LeaderID, st.CommitIndex, st.LastApplied)
	}
}
