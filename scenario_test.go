package main

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// applyTracker 收集每个节点实际应用过的日志，并检查同一下标上的命令是否一致。
type applyTracker struct {
	mu      sync.Mutex
	applied map[int]map[int]string // nodeID -> index -> command
	errs    []string
	done    chan struct{}
}

func newApplyTracker(t *testing.T, nodes []*Node) *applyTracker {
	t.Helper()

	tr := &applyTracker{
		applied: make(map[int]map[int]string, len(nodes)),
		done:    make(chan struct{}),
	}
	for _, n := range nodes {
		tr.applied[n.ID] = make(map[int]string)
		go func(n *Node) {
			for {
				select {
				case <-tr.done:
					return
				case msg := <-n.ApplyCh:
					tr.mu.Lock()
					if old, ok := tr.applied[n.ID][msg.Index]; ok && old != msg.Command {
						tr.errs = append(tr.errs,
							fmt.Sprintf("节点 %d 下标 %d 先后应用了 %q 和 %q", n.ID, msg.Index, old, msg.Command))
					}
					tr.applied[n.ID][msg.Index] = msg.Command
					tr.mu.Unlock()
				}
			}
		}(n)
	}

	t.Cleanup(func() { close(tr.done) })
	return tr
}

// waitFor 等到指定节点都应用了 1..upto 的日志，然后检查它们的内容是否一致。
func (tr *applyTracker) waitFor(t *testing.T, nodes []*Node, upto int, timeout time.Duration) {
	t.Helper()

	waitUntil(t, timeout, func() bool {
		tr.mu.Lock()
		defer tr.mu.Unlock()

		if len(tr.errs) > 0 {
			return true
		}
		for _, n := range nodes {
			m := tr.applied[n.ID]
			for i := 1; i <= upto; i++ {
				if _, ok := m[i]; !ok {
					return false
				}
			}
		}
		return true
	})

	tr.check(t, nodes, upto)
}

func (tr *applyTracker) check(t *testing.T, nodes []*Node, upto int) {
	t.Helper()

	tr.mu.Lock()
	if len(tr.errs) > 0 {
		msg := strings.Join(tr.errs, "; ")
		tr.mu.Unlock()
		t.Fatal(msg)
	}

	for i := 1; i <= upto; i++ {
		var want string
		var have bool
		for _, n := range nodes {
			cmd, ok := tr.applied[n.ID][i]
			if !ok {
				tr.mu.Unlock()
				t.Fatalf("节点 %d 没有应用下标 %d", n.ID, i)
			}
			if !have {
				want, have = cmd, true
			} else if cmd != want {
				tr.mu.Unlock()
				t.Fatalf("下标 %d 应用不一致: %q vs %q（节点 %d）", i, want, cmd, n.ID)
			}
		}
	}
	tr.mu.Unlock()
}

func waitSingleLeader(t *testing.T, c *cluster, timeout time.Duration) *Node {
	t.Helper()
	waitUntil(t, timeout, func() bool { return len(c.leaders()) == 1 })
	return c.leaders()[0]
}

// submitCommand 反复找当前 Leader，直到它接受命令。
func submitCommand(t *testing.T, c *cluster, cmd string) int {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range c.leaders() {
			if idx, _, ok := n.Start(cmd); ok {
				return idx
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("3 秒内没有 Leader 接受命令 %q", cmd)
	return 0
}

// 剧本 2：反复断开当前 Leader，再连回来。
func TestScenarioLeaderChurn(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	leader := waitSingleLeader(t, c, 2*time.Second)

	for round := 0; round < 5; round++ {
		old := leader
		c.net.SetNodeOnline(old.ID, false)

		waitUntil(t, time.Second, func() bool {
			ls := c.leaders()
			return len(ls) == 1 && ls[0].ID != old.ID
		})
		leader = c.leaders()[0]

		c.net.SetNodeOnline(old.ID, true)
		waitUntil(t, time.Second, func() bool {
			_, isLeader := old.Status()
			return !isLeader
		})

		if got := len(c.leaders()); got != 1 {
			t.Fatalf("第 %d 轮后 Leader 数量 = %d, want 1", round+1, got)
		}
	}
}

// 剧本 3：5 节点断 2 台，持续写入仍然成功。
func TestScenarioFiveWithTwoDown(t *testing.T) {
	c := newCluster(t, 5)
	c.start()
	leader := waitSingleLeader(t, c, 2*time.Second)
	tracker := newApplyTracker(t, c.nodes)

	var down []*Node
	for _, n := range c.nodes {
		if n.ID == leader.ID || len(down) == 2 {
			continue
		}
		n.Stop()
		c.net.SetNodeOnline(n.ID, false)
		down = append(down, n)
	}

	const count = 10
	for i := 1; i <= count; i++ {
		submitCommand(t, c, fmt.Sprintf("five2-%d", i))
	}

	var online []*Node
	for _, n := range c.nodes {
		if c.net.IsOnline(n.ID) {
			online = append(online, n)
		}
	}
	tracker.waitFor(t, online, count, 3*time.Second)
}

// 剧本 4：5 节点断 3 台，写入不提交；恢复 2 台后提交并应用。
func TestScenarioFiveWithThreeDown(t *testing.T) {
	c := newCluster(t, 5)
	c.start()
	leader := waitSingleLeader(t, c, 2*time.Second)

	var down []*Node
	for _, n := range c.nodes {
		if n.ID == leader.ID || len(down) == 3 {
			continue
		}
		n.Stop()
		c.net.SetNodeOnline(n.ID, false)
		down = append(down, n)
	}

	idx, _, ok := leader.Start("x=1")
	if !ok {
		t.Fatal("Leader Start 失败")
	}

	time.Sleep(500 * time.Millisecond)
	if st := leader.Snapshot(); st.CommitIndex >= idx {
		t.Fatalf("少数派下 commitIndex = %d, 不应提交 %d", st.CommitIndex, idx)
	}
	select {
	case msg := <-leader.ApplyCh:
		t.Fatalf("少数派下不应该应用日志: %+v", msg)
	default:
	}

	// 恢复 2 台，凑够 3 台的多数派
	c.net.SetNodeOnline(down[0].ID, true)
	c.net.SetNodeOnline(down[1].ID, true)

	msgs := collectApply(t, leader, 1, 2*time.Second)
	if msgs[0].Index != idx || msgs[0].Command != "x=1" {
		t.Fatalf("应用消息 = %+v, want index=%d command=x=1", msgs[0], idx)
	}
}

// 剧本 5：Leader + 1 个 Follower 被隔离到少数派，多数派继续提交；恢复后少数派数据被丢弃。
func TestScenarioMinorityPartition(t *testing.T) {
	c := newCluster(t, 5)
	c.start()
	oldLeader := waitSingleLeader(t, c, 2*time.Second)
	tracker := newApplyTracker(t, c.nodes)

	var follower *Node
	for _, n := range c.nodes {
		if n.ID != oldLeader.ID {
			follower = n
			break
		}
	}

	minority := map[int]bool{oldLeader.ID: true, follower.ID: true}
	c.net.SetGroup(oldLeader.ID, 1)
	c.net.SetGroup(follower.ID, 1)
	for _, n := range c.nodes {
		if !minority[n.ID] {
			c.net.SetGroup(n.ID, 2)
		}
	}

	// 少数派的旧 Leader 仍然能接受写入，但凑不够多数派，不会提交
	if _, _, ok := oldLeader.Start("minority"); !ok {
		t.Fatal("少数派 Leader Start 失败")
	}

	// 多数派选出新 Leader
	waitUntil(t, 3*time.Second, func() bool {
		for _, n := range c.nodes {
			if minority[n.ID] {
				continue
			}
			if _, isLeader := n.Status(); isLeader {
				return true
			}
		}
		return false
	})

	var majorityLeader *Node
	for _, n := range c.nodes {
		if minority[n.ID] {
			continue
		}
		if _, isLeader := n.Status(); isLeader {
			majorityLeader = n
			break
		}
	}
	if majorityLeader == nil {
		t.Fatal("多数派没有选出 Leader")
	}

	const count = 3
	for i := 1; i <= count; i++ {
		if _, _, ok := majorityLeader.Start(fmt.Sprintf("majority-%d", i)); !ok {
			t.Fatal("多数派 Start 失败")
		}
	}

	var majorityNodes []*Node
	for _, n := range c.nodes {
		if !minority[n.ID] {
			majorityNodes = append(majorityNodes, n)
		}
	}
	tracker.waitFor(t, majorityNodes, count, 3*time.Second)

	// 恢复网络
	c.net.ClearPartition()

	// 所有节点最终和多数派 Leader 一致
	waitUntil(t, 3*time.Second, func() bool {
		want := logOf(majorityLeader)
		for _, n := range c.nodes {
			if !sameLog(logOf(n), want) {
				return false
			}
		}
		return true
	})

	tracker.waitFor(t, c.nodes, count, 3*time.Second)

	// 少数派那条未提交日志必须被丢弃
	for _, n := range c.nodes {
		for _, entry := range logOf(n) {
			if entry.Command == "minority" {
				t.Fatalf("节点 %d 的日志里仍有少数派数据: %+v", n.ID, logOf(n))
			}
		}
	}
}

// 剧本 6：10% 随机丢包下持续写入，最终所有节点应用相同的命令序列。
func TestScenarioPacketLoss(t *testing.T) {
	c := newCluster(t, 3)
	c.net.SetFaults(0.1, time.Millisecond, 10*time.Millisecond)
	tracker := newApplyTracker(t, c.nodes)
	c.start()

	waitSingleLeader(t, c, 3*time.Second)

	const count = 30
	for i := 1; i <= count; i++ {
		submitCommand(t, c, fmt.Sprintf("loss-%d", i))
	}
	tracker.waitFor(t, c.nodes, count, 8*time.Second)
}

// 剧本 7：0~50ms 随机延迟（可能乱序）下持续写入。
func TestScenarioRandomDelay(t *testing.T) {
	c := newCluster(t, 3)
	c.net.SetFaults(0, 0, 50*time.Millisecond)
	tracker := newApplyTracker(t, c.nodes)
	c.start()

	waitSingleLeader(t, c, 4*time.Second)

	const count = 20
	for i := 1; i <= count; i++ {
		submitCommand(t, c, fmt.Sprintf("delay-%d", i))
	}
	tracker.waitFor(t, c.nodes, count, 8*time.Second)
}

// 剧本 8：基本场景反复运行。想跑更多轮可以改 rounds，或直接用 go test -count=N。
func TestScenarioRepeated(t *testing.T) {
	const rounds = 3

	for round := 0; round < rounds; round++ {
		t.Run(fmt.Sprintf("round-%d", round), func(t *testing.T) {
			c := newCluster(t, 3)
			c.start()
			waitSingleLeader(t, c, 2*time.Second)
			tracker := newApplyTracker(t, c.nodes)

			const count = 5
			for i := 1; i <= count; i++ {
				submitCommand(t, c, fmt.Sprintf("round%d-%d", round, i))
			}
			tracker.waitFor(t, c.nodes, count, 3*time.Second)
		})
	}
}
