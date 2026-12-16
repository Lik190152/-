# ezraft 复习错题本

> 记录复习过程中没答上来（或需要补充完整）的问题，持续按条目追加，方便回头快速巩固。

---

## 条目 1：为什么 `close(stopCh)` 能广播唤醒所有协程，而 `stopCh <- v` 不行？

**原题（对应 `raft.go` `Stop()` / `election.go` `ticker()` / `commit.go` `applier()`）：**
为什么用 `close(n.stopCh)` 可以一次性通知 `ticker`、`startHeartbeat`、`applier` **所有**协程退出？如果改成往 channel 里发信号（`n.stopCh <- struct{}{}`），效果有什么不同？

### 解题过程
1. **看 Go channel 底层结构（`runtime.hchan`）**：
   - 每个 channel 内部都维护着一个**等待接收的协程链表 `recvq`**。
   - 当 `ticker`、`startHeartbeat`、`applier` 都在 `select` 里等待 `<-n.stopCh` 时，它们都会被挂到 `n.stopCh` 的 `recvq` 队列里休眠。
2. **推演“发送数据” (`n.stopCh <- struct{}{}`) 会发生什么**：
   - Go 对 channel 发送操作是**一对一交付**：运行时只从 `recvq` 队列头部**取出 1 个协程**，把值交给它并唤醒，队列里剩下的 2 个协程继续阻塞。
   - 想要停掉 3 个协程就必须知道准确数量并发送 3 次——而在并发运行中（心跳协程随时可能新启动或退出），根本无法提前知道有多少协程在等。
3. **推演“关闭通道” (`close(n.stopCh)`) 会发生什么**：
   - 运行时先把 `hchan.closed` 标志置为 `1`；
   - 随后遍历整个 `recvq` 队列，**把里面所有休眠的协程一次性全部唤醒**，每个协程都会立刻读到元素类型的零值（若是双返回值写法 `v, ok := <-ch`，则 `ok == false`）；
   - 之后哪怕有新协程再来读 `<-n.stopCh`，看到 `closed == 1` 也会直接返回零值，**永不阻塞**。

### 标准答案
- **`ch <- v` 是一对一通知**：发一次只能唤醒 1 个等待的协程，其余协程仍然阻塞。
- **`close(ch)` 是一对多广播**：关闭 channel 会立即唤醒所有阻塞在 `<-ch` 的协程，且后续任意读取都会立刻返回零值而不阻塞，因此非常适合用来广播“全局退出”信号。
- **补充细节**：
  - `stopCh` 使用 `chan struct{}` 是因为空结构体 `struct{}` 占 **0 字节内存**，语义上明确表示“只传信号，不传数据”。
  - 对已关闭的 channel 再次 `close` 会直接 `panic: close of closed channel`，所以外层必须用 `sync.Once` 保证最多只关闭一次。

> **一句话记忆**：发数据叫醒一个人，关管道叫醒所有人。

---

## 条目 2：为什么不能直接写 `entries: n.Log[next:]` 发送给 Follower？

**原题（对应 `replication.go` `sendAppendEntries()`）：**
在 Leader 准备给 Follower 发日志时，为什么不能直接写 `entries: n.Log[next:]`？（从 Go 切片底层结构和多协程并发的角度分析）

### 解题过程
1. **拆解 Go 切片（Slice）的底层结构**：
   - Go 的切片并不是独立数组，而是一个仅占 24 字节（64 位机）的头部结构体 `reflect.SliceHeader`：
     ```
     Slice = { ptr: 指向底层数组起始地址, len: 长度, cap: 容量 }
     ```
   - 执行子切片 `entries := n.Log[next:]` 时，**不会拷贝任何元素**，只会新创建一个切片头，让 `entries.ptr` 直接指向 `n.Log` **同一块底层数组**的第 `next` 个元素位置。
2. **还原多协程并发下的时间线**：
   - **T1**：Leader 在锁内执行 `entries := n.Log[next:]`，然后**释放锁**，把 `entries` 交给 RPC 协程准备发给 Follower（锁外读 `entries`）。
   - **T2**：与此同时，原 Leader 发现更大任期退位成 Follower，并收到新 Leader 发来的冲突日志，在锁内执行截断并追加：
     ```go
     n.Log = n.Log[:idx]
     n.Log = append(n.Log, newEntries...)
     ```
   - **T3**：因为 `n.Log[:idx]` 后面还有剩余容量，`append` 会**直接原地覆写那块共享的底层数组**！
   - **后果**：RPC 协程正在锁外读这块内存，另一个协程正在写这块内存 → **发生数据竞争（Data Race）**，发出去的日志内容在半路被篡改。

### 标准答案
Go 切片底层由 `{ptr, len, cap}` 三元组构成，子切片 `n.Log[next:]` 与原切片 `n.Log` **共享同一块底层数组**。在锁外将共享切片交给其他协程发送 RPC 时，一旦原节点后续修改、截断或追加 `n.Log`，就会原地覆写同一片内存，造成**数据竞争和日志数据损坏**。因此跨协程传递切片前必须在锁内做独立拷贝。

> **一句话记忆**：子切片只换头不搬家，跨协程必须深拷贝。

---

## 条目 3：`append([]LogEntry(nil), n.Log[next:]...)` 在底层干了什么？

**原题（对应 `replication.go` `sendAppendEntries()`）：**
`entries: append([]LogEntry(nil), n.Log[next:]...)` 这行代码在底层具体执行了哪些步骤？相比 `make` + `copy` 有什么好处？

### 解题过程
1. **拆解语法元素**：
   - `[]LogEntry(nil)`：把 `nil` 显式类型转换为一个 `[]LogEntry` 类型的空切片（`ptr=nil, len=0, cap=0`，没有关联任何底层数组）。
   - `n.Log[next:]...`：用 `...` 将子切片中的元素展开，作为可变参数传给 `append`。
2. **分两种情况看底层内存行为**：
   - **情况 A：`n.Log[next:]` 非空（有日志要发）**：
     - `append` 检查目标切片 `[]LogEntry(nil)` 的容量（`cap == 0`），发现放不下；
     - 于是调用运行时在堆上**重新分配一块全新的独立底层数组**；
     - 把 `n.Log[next:]` 里的每个 `LogEntry`（值类型）逐个内存拷贝到新数组里，返回指向这块新数组的切片。
     - 从此 `entries` 与 `n.Log` 的底层数组完全独立，互不影响。
   - **情况 B：`n.Log[next:]` 为空（纯心跳，没有新日志）**：
     - 没有任何元素需要追加，`append` **直接原样返回 `nil`**，**零内存分配（0 alloc）**。
3. **对比 `make([]LogEntry, len(src))` + `copy(dst, src)`**：
   - 效果在非空时等价；但 `append([]T(nil), src...)` 写起来只要一行，而且在 `src` 为空切片时不会多分配一个非 `nil` 的切片对象（如果 `src` 非空且元素里不含指针/子切片，它就是完整的深拷贝）。

### 标准答案
1. `[]LogEntry(nil)` 构造一个无底层数组的 `nil` 切片作为起点，`...` 将 `n.Log[next:]` 展开传入 `append`。
2. 当 `n.Log[next:]` 非空时，`append` 自动分配一块**全新的底层数组**并将所有 `LogEntry` 值拷贝进去，彻底切断与 `n.Log` 的内存共享。
3. 当 `n.Log[next:]` 为空（心跳场景）时，直接返回 `nil`，做到**零内存分配**。

> **一句话记忆**：`append([]T(nil), s...)` = 一行安全拷贝切片，非空分新家，为空零开销。

---

## 条目 4：为什么绝不能持锁发 RPC？如何推演出死锁？

**原题（对应并发编程纪律一，`election.go` / `replication.go` / `network.go`）：**
为什么绝不能在持有 `n.mu` 时发送 RPC？请给出一个具体的两节点（A 和 B）交互顺序，说明持锁发 RPC 怎么导致死锁。

### 解题过程
1. **回忆锁的互斥特性**：`sync.Mutex` 同一时刻只允许 1 个协程持有；其他协程调用 `Lock()` 必须一直等到持有者 `Unlock()`。
2. **在进程内模拟网络中，发 RPC 的调用链**：
   - 节点 A 调用 `SendRequestVote(A, B, args)` → 实际是 **A 的协程直接进入 `B.HandleRequestVote(args)`** → 尝试获取 `B.mu`。
3. **构造双节点并发时序（AB-BA 死锁）**：
   假设节点 A 和节点 B 几乎同时选举超时，互相向对方拉票：
   - **时刻 1**：协程 1（代表 A）拿到 **`A.mu`**，未释放就发起 RPC 调用 `B.HandleRequestVote()` → 卡在 `B.mu.Lock()`。
   - **时刻 2**：协程 2（代表 B）拿到 **`B.mu`**，未释放就发起 RPC 调用 `A.HandleRequestVote()` → 卡在 `A.mu.Lock()`。
   - **结果**：
     - 协程 1 握着 `A.mu`，死等协程 2 释放 `B.mu`；
     - 协程 2 握着 `B.mu`，死等协程 1 释放 `A.mu`；
     - 形成循环等待，**永久死锁**！
4. **除了死锁之外的第二个严重后果**：
   - RPC 涉及网络延迟（模拟网络里是 `time.Sleep`，真实网络是 TCP 往返）。如果持锁等待 RPC 返回，整个节点在这几十毫秒甚至几秒内完全卡死，无法响应心跳、无法处理投票、也无法接收 `Start()`。

### 标准答案
1. **会导致经典的 AB-BA 死锁**：当节点 A 持 `A.mu` 给 B 发 RPC（需要拿 `B.mu`），同时节点 B 持 `B.mu` 给 A 发 RPC（需要拿 `A.mu`）时，双方互相等待对方释放锁，程序永久卡死。
2. **会严重阻塞节点**：RPC 等待网络 I/O 期间一直占着节点锁，会堵死该节点的所有其他并发操作。
3. **正确写法（固定三段式）**：
   ```go
   n.mu.Lock()
   // 1. 准备并拷贝要发的参数
   n.mu.Unlock()

   // 2. 锁外发送 RPC
   reply, err := n.net.Send...(args)

   n.mu.Lock()
   // 3. 重新加锁后，先检查 Role/CurrentTerm 确认状态没变，再处理回复
   n.mu.Unlock()
   ```

> **一句话记忆**：A 抱 A 等 B、B 抱 B 等 A → 必死锁；发 RPC 前一定先放锁。

---

## 条目 5：Follower 追加日志时，为什么不能直接截断 `PrevLogIndex` 之后的内容？

**原题（对应 `replication.go` `HandleAppendEntries()`）：**
通过 `PrevLogIndex` / `PrevLogTerm` 一致性检查后，为什么不能直接写 `n.Log = append(n.Log[:args.PrevLogIndex+1], args.Entries...)`，而必须逐条比对、遇到任期冲突才截断？

### 解题过程
1. **不要只看正常顺序，要构造“网络乱序”反例**：

```mermaid
sequenceDiagram
    participant L as Leader
    participant F as Follower (初始只有 [1])
    L->>F: T1 发出 R1: Prev=1, Entries=[2, 3] (路上堵车，晚到)
    L->>F: T2 发出 R2: Prev=1, Entries=[2, 3, 4, 5] (抄近道，先到!)
    Note over F: T3 先收到 R2 → 日志变成 [1][2][3][4][5] (4, 5 甚至已提交)
    Note over F: T4 迟到的 R1 到达 → Prev=1 依然匹配!
```

   **T4 收到迟到的 R1（`PrevLogIndex=1, Entries=[2, 3]`）时，两种写法对比：**

```
收到 R1 前 Follower 的日志:
下标:      1    2    3    4    5
日志:     [1]  [2]  [3]  [4]  [5]    (4、5 已经收到，甚至已提交!)

❌ 错误写法：一刀切截断 n.Log = append(n.Log[:2], [2, 3]...)
下标:      1    2    3    4    5
日志:     [1]  [2]  [3]  (砍!) (砍!)  ← 已提交的 4、5 直接丢了!

✅ 正确写法：逐条比对 args.Entries = [2, 3]
  - 查下标 2：已有 [2]，任期相同 → continue 跳过
  - 查下标 3：已有 [3]，任期相同 → continue 跳过
  - 循环结束，不截断!
下标:      1    2    3    4    5
日志:     [1]  [2]  [3]  [4]  [5]    ← 4、5 完好无损!
```

2. **什么情况下才会真的截断？**
   - 只有遇到**同下标、任期不同**时（例如 Follower 下标 2 是旧 Leader 写的 `[任期1]`，而新 Leader 发来 `[任期2]`），`n.Log[idx].Term != entry.Term` 成立，才执行 `n.Log = n.Log[:idx]` 砍掉冲突点及之后的脏数据，再接上新日志。

### 标准答案
网络会发生**乱序**（甚至空心跳或旧短包晚到）。如果较新的长请求先到、较旧的短请求后到，旧请求的 `PrevLogIndex` 依然能通过一致性检查；一刀切截断会**误删已经追加甚至已提交的尾部日志**。因此必须逐条比对，相同任期跳过，仅在发现同下标任期不同（真正冲突）时才截断。

> **一句话记忆**：防乱序旧包“削足适履”，同任期跳过，真冲突才截断。

---

## 条目 6：为什么只查前一条（`PrevLogIndex` / `PrevLogTerm`）就能保证前面所有日志都一致？

**原题（对应 Raft 日志匹配特性 Log Matching Property）：**
Follower 只比对了 `PrevLogIndex` 这一条的任期，凭什么确定 `1 .. PrevLogIndex` 所有日志的内容都和 Leader 完全相同？

### 解题过程
拆成**两个缺一不可的推论**（你答对了第 2 步的归纳直觉，补上第 1 步的前提就完整了）：
1. **前提一：同下标 + 同任期 ⇒ 内容必相同**
   - 每个任期最多只有 **1 个 Leader**；
   - 该 Leader 在同一个日志下标上**最多只写一条命令，且永不修改**。
   - 因此只要两台机器在下标 `k` 处任期都是 `T`，那条日志一定来自任期 `T` 的同一个 Leader，命令内容必然一模一样。
2. **前提二：数学归纳法（多米诺骨牌）**
   - 任何一条下标 `k` 的日志当初能写进节点，都必须先通过 `k-1` 的一致性检查——说明它在下标 `k-1` 处也和当初写下 `k` 的那个 Leader 任期相同；
   - 由前提一，`k-1` 内容相同；同理倒推 `k-2`、`k-3`……一直推回下标 `0`（占位哨兵），前面所有条目必然全部相同。

### 标准答案
这就是 Raft 的**日志匹配特性（Log Matching Property）**：
1. 同一任期最多一个 Leader，且在同一下标只写一次不修改 ⇒ **同下标同任期，命令内容必相同**；
2. 每条日志追加前都必须验证前一条的下标与任期一致 ⇒ 用**归纳法**往前推，只要某一下标任期相同，从头到该下标的所有日志必然完全一致。

> **一句话记忆**：同任期一主一写定单条，前条校验归纳定全篇。

---

## 条目 7：为什么 `applyCommitted()` 不能持锁写 `ApplyCh`？

**原题（对应 `commit.go` `applyCommitted()`）：**
为什么不能拿着 `n.mu` 锁直接写 `n.ApplyCh <- msg`，而要先在锁内拷贝 `msgs`、更新 `n.LastApplied`，解锁后再往 `ApplyCh` 发送？

### 解题过程
1. **理解 `n.mu` 的作用**：
   - `n.mu` 是整个节点唯一的一把大门钥匙：收心跳（`HandleAppendEntries`）、投票（`HandleRequestVote`）、超时巡检（`tick`）、接收写入（`Start`）全都要抢这把锁。
2. **理解 `n.ApplyCh <- msg` 什么时候会阻塞**：
   - `ApplyCh` 的另一头是**外部业务状态机**（我们控制不了它的消费速度）。
   - 如果业务处理慢（或者某个测试根本没人读 `ApplyCh`），缓冲区满后，`n.ApplyCh <- msg` 就会**原地卡死**，一直等到有人取走消息才继续。
3. **推演持锁阻塞的后果**：
   - `applier` 抱着 `n.mu` 卡死在 `n.ApplyCh <- msg` 上；
   - 此时发来的心跳、投票、定时巡检全卡在 `n.mu.Lock()` 门外进不去 → **整个节点彻底僵死**，收不到心跳进而被集群当成宕机；
   - 更糟的是，如果状态机收到消息后顺手调一下 `n.Status()`（也要拿 `n.mu`），还会形成**直接死锁**。

### 标准答案
`n.ApplyCh <- msg` 的消费速度取决于外部状态机，随时可能因缓冲区满而**阻塞**。如果持有 `n.mu` 锁时发生阻塞，会导致整个节点无法处理心跳、投票和写入（甚至引发死锁）。正确做法是：**锁内只做纯内存、绝不阻塞的快操作**（拷贝待应用切片、更新 `LastApplied`），立刻 `Unlock()`，再在锁外发送 `ApplyCh`。

> **一句话记忆**：锁内只做微秒级内存操作；凡是可能卡住的事（发 RPC、写 channel、Sleep）全放锁外。

---

## 条目 8：`select` 的 `default` 是必须的吗？容量为 1 的 `applyNotify` 连续提交 5 次为什么不会漏日志？

**原题（对应 `raft.go` `notifyApply()` / `commit.go` `applier()`）：**
```go
select {
case n.applyNotify <- struct{}{}:
default:
}
```
1. 为什么这个 `select` 要加 `default`？（是 Go 语法强制要求的吗？）
2. `applyNotify` 容量只有 1，如果连续提交了 5 次日志，会不会漏掉通知？

### 解题过程
1. **纠正误区一：`select` 并不强制要求 `default`**
   - **没有 `default`**：所有 `case` 都不就绪时，`select` 会**阻塞休眠**，直到某个 channel 就绪（例如 `ticker()` 和 `applier()` 的主循环都没有 `default`，故意让它睡着等事件）。
   - **加上 `default`**：把 channel 操作变成**非阻塞（试一下，塞不进就立刻走）**。
   - 这里必须加 `default`，是因为 `notifyApply()` 是在**持有 `n.mu` 锁**的函数（`advanceCommitLocked` / `HandleAppendEntries`）里调用的！如果槽满了不走 `default` 而去阻塞等 `applier`，就会持锁卡死。
2. **纠正误区二：容量 1 的 channel 确实装不下 5 个信号，后 4 次会被 `default` 丢弃**
   - 缓冲容量为 1 的 channel，**同一时刻最多存 1 个元素**；没人取走时，第 2～5 次尝试发送都会因为槽满而直接走 `default` 丢弃（相当于把 5 次提醒合并成 1 次）。
3. **那为什么合并丢弃了 4 次信号，却绝对不会漏掉那 5 条日志？**
   - 因为 `applyNotify` **不是传日志数据的队列**，它只是**“门铃”**；真正的数据和进度存在 `n.Log` 和 `n.CommitIndex` 里！
   - **情况 A（`applier` 还在睡觉）**：连续提交 5 次把 `CommitIndex` 推到 5，槽里留着 1 个门铃信号 → `applier` 醒来执行 `applyCommitted()`，一次循环直接把 `(LastApplied, CommitIndex]` 也就是 **1～5 全部打包搬走**。
   - **情况 B（`applier` 正在锁外发送 1～3 时，4、5 又提交了）**：`applier` 刚才醒来时已经把槽里的旧门铃取走了（槽空了）→ 4、5 提交时按门铃，新信号稳稳放进槽里 → 等 `applier` 发完 1～3 回到 `select`，立刻看到槽里还有 1 个新信号，马上再跑一轮把 **4～5 全部搬走**。

### 标准答案
1. **`default` 不是语法必须，而是用来实现“非阻塞发送”**：因为 `notifyApply()` 在持锁状态下被调用，加上 `default` 能保证在通道满时立刻返回而不阻塞。
2. **容量 1 足够且不会漏日志**：连续 5 次提交确实会把多余的 4 次唤醒信号合并丢弃，但 `applyNotify` 只负责“按门铃唤醒”，不传日志本身；`applier` 每次醒来都会把 `(LastApplied, CommitIndex]` 区间内**所有未应用的日志一次性排空**，即使在发送期间又有新提交，空出来的 1 个缓冲槽也会留住下一次唤醒信号，因此永不漏日志。

> **一句话记忆**：无 `default` 等到天荒，有 `default` 试完就走；门铃按 5 下并成 1 下，醒来按水位线全量搬空。

---

## 条目 9：为什么 Leader 不能直接提交“已经过半的旧任期日志”？（Figure 8 本质）

**原题（对应 `commit.go` `advanceCommitLocked()`）：**
```go
if n.Log[idx].Term != n.CurrentTerm {
    continue // 只允许 n.Log[idx].Term == n.CurrentTerm 的日志直接触发提交
}
```
Leader 推进 `CommitIndex` 时，为什么光看“超过半数节点都复制了下标 `idx`”还不够，必须跳过非当前任期的旧日志？

### 解题过程
1. **先区分代码写法**：`if n.Log[idx].Term != n.CurrentTerm { continue }` 是“早退跳过”，逻辑等价于“**只直接提交 `Term == CurrentTerm` 的日志**”。
2. **推演不加这行会出什么事（论文 Figure 8 缩略版）**：
   - 5 个节点 S1～S5。S1 在任期 2 写了 `[2]`（只在 S1、S2），随后宕机；
   - S5 当选任期 3 Leader，在同一下标写了 `[3]`（还没复制出去），随后宕机；
   - S1 恢复并当选**任期 4** Leader，继续把旧日志 `[2]` 复制给 S3 → 此时 `[2]` 在 S1、S2、S3 上（**3/5 过半了！**）。
   - **如果不加限制、直接提交 `[2]`**：随后 S1 又宕机，S5 恢复发起选举。S5 末尾日志任期是 **`3`**，比 S2、S3 的 **`2`** 和 S4 的 **`1`** 都新 → **符合规则一（选举限制）**，S5 顺利拿到 S2、S3、S4 的选票当选，并用 `[3]` 覆盖掉所有人下标 2 的 `[2]`！**已提交的数据丢失！**
3. **加上限制后为什么就安全了？**
   - S1 忍住不靠数副本提交旧的 `[2]`，而是先把**当前任期 4** 的新日志 `[4]` 复制到多数派（S1、S2、S3）再提交下标 3（日志匹配特性顺带把前面的 `[2]` 间接提交）。
   - 此时多数派 S1、S2、S3 末尾任期全被抬高到了 **`4`**，S5（末尾任期 `3`）再也拿不到多数票，不可能覆盖 `[2]`。

### 标准答案
**旧任期日志即使副本过半，也不代表安全**——因为其他离线节点可能握有更高旧任期的冲突日志，能通过“选举限制”当选并覆盖它。Leader 只能对**当前任期**的日志通过数副本直接提交；当前任期日志过半后，多数派末尾的任期都已不小于当前任期，彻底封死旧冲突日志当选的可能，同时凭借日志匹配特性把前面所有旧任期日志一并间接提交。

> **一句话记忆**：旧任期过半挡不住更大旧任期翻盘；当前任期过半才锁死全局，顺带捎带提交旧日志。

---

## 条目 10：什么时候用 `map`？为什么必须 `make` 初始化？

**原题（对应 `network.go` `NewNetwork()`）：**
为什么这里要用 `map` 以及必须用 `make(map[...])` 初始化 `nodes`、`offline`、`group`？对 `nil` map 读和写分别会发生什么？

### 解题过程
1. **什么时候用 `map`？**
   - 当你需要**按一个键（Key）在 $O(1)$ 时间内快速查找/修改对应的值**时用 `map`。
   - 比如本项目里：按节点 `ID` 找 `*Node`（`nodes[id]`）、查某节点是否离线（`offline[id]`）、查分区号（`group[id]`）、查每个 peer 的复制进度（`NextIndex[peer]` / `MatchIndex[peer]`）。
   - 用 `map` 不要求 ID 必须从 0 开始连续编号，也不需要每次 `for` 循环遍历查找。
2. **为什么必须用 `make(map[...])`（或 `map[K]V{}`）初始化？**
   - Go 里 `map` 是引用类型（底层是指向哈希表结构 `runtime.hmap` 的指针），它的**零值是 `nil`**（没有分配底层哈希表）。
   - **读 `nil` map**：安全，不会报错，直接返回 value 类型的零值（例如 `false`、`0`、`nil`）。
   - **写 `nil` map**：因为没有底层哈希表可写，直接触发运行时崩溃 **`panic: assignment to entry in nil map`**！
   - 所以凡是后面会执行 `m[k] = v` 写入的 `map`，在创建结构体时必须先 `make` 初始化成非 `nil` 的空 map。

### 标准答案
需要按 Key 做 $O(1)$ 查找/映射时使用 `map`；`map` 的零值是 `nil`，读 `nil` map 返回零值，但写 `nil` map 会直接 `panic`，因此在写入前必须用 `make(map[K]V)` 分配底层哈希表。

> **一句话记忆**：`map` 零值是 `nil`，可读不可写；要写先 `make`。

---

## 条目 11：`sync.Mutex`（互斥锁）和 `sync.RWMutex`（读写锁）有什么区别？各适合什么场景？

**原题（对应 `network.go` vs `raft.go`）：**
为什么 `Network` 选用 `sync.RWMutex`，而 `Node` 选用普通的 `sync.Mutex`？它们在并发行为上有什么区别？

### 解题过程
1. **对比两种锁的放行规则**：
   | 锁类型 | 读-读并发 | 读-写并发 | 写-写并发 |
   |---|:---:|:---:|:---:|
   | `sync.Mutex`（互斥锁） | ❌ 互斥排队 | ❌ 互斥排队 | ❌ 互斥排队 |
   | `sync.RWMutex`（读写锁） | ✅ **允许同时读** | ❌ 互斥排队 | ❌ 互斥排队 |
2. **结合本项目两处场景看选型**：
   - **`Network` 用 `sync.RWMutex`（读多写少）**：
     - 集群运行期间，所有节点每秒发起大量 RPC，每次都要查 `nodes`、`offline`、`group`、`dropRate`（全是 `RLock()` 读操作）；
     - 只有测试偶尔断网/分区才调 `SetNodeOnline` / `SetGroup`（`Lock()` 写操作）。
     - 用 `RWMutex` 可以让多个节点的 RPC **同时并发查网络路由表，互不阻塞**。
   - **`Node` 用 `sync.Mutex`（写操作占比高）**：
     - 节点几乎每个操作都会修改字段（收心跳改 `VoteDDL`/`Log`、投票改 `VotedFor`/`VoteDDL`、`tick` 改 `Role`/`CurrentTerm`、`Start` 追加 `Log`），纯读很少。
     - `RWMutex` 内部维护读者计数开销比 `Mutex` 略大，在写多或读写均衡的场景下直接用 `Mutex` 更简单、更快。

### 标准答案
- `sync.Mutex` 无论读写每次只允许 1 个协程进入；`sync.RWMutex` 允许**多个读锁（`RLock`）同时并发进入**，仅在写锁（`Lock`）时独占。
- **读远多于写**的场景（如 `Network` 路由表）适合 `sync.RWMutex`；**写频繁或读写均衡**的场景（如 `Node` 状态机）用 `sync.Mutex` 更简洁高效。

> **一句话记忆**：读写锁“读读并发、写必独占”，读多写少才划算。

---

## 条目 12：Leader 更新 `MatchIndex` 为什么不能用 `len(n.Log)-1`，且必须判断 `newMatch > MatchIndex`？

**原题（对应 `replication.go` `sendAppendEntries()`）：**
```go
newMatch := args.PrevLogIndex + len(args.Entries)
if newMatch > n.MatchIndex[req.peer] {
    n.MatchIndex[req.peer] = newMatch
}
```
1. 为什么不能直接写成 `n.MatchIndex[req.peer] = len(n.Log) - 1`？
2. 为什么要加 `if newMatch > n.MatchIndex[req.peer]`？

### 解题过程
1. **为什么不能用 `len(n.Log) - 1`？（防“还没发出去就被当成已确认”）**
   - **T1**：Leader 当时日志长 3，发 RPC 给 Follower（`PrevLogIndex=1, Entries=[2, 3]`）。
   - **T2（等回复的空窗期）**：客户端又调了两次 `Start()`，Leader 自己的 `n.Log` 涨到了 **5**，但 4 和 5 **根本不在 T1 那次请求里**！
   - **T3**：T1 的成功回复回来了，Follower 实际只确认到下标 **3**。如果误写成 `len(n.Log)-1`（5），Leader 就会错以为多数派已经复制了 4 和 5，**提前错误提交未复制的日志**，一旦 Leader 宕机数据必丢！
   - 因此只能确认本次实际携带的范围：`args.PrevLogIndex + len(args.Entries)`。
2. **为什么要判断 `newMatch > n.MatchIndex[req.peer]`？（防网络乱序倒退）**
   - **T1**：发请求 R1（带到下标 3）；
   - **T2**：发请求 R2（带到下标 5）；
   - **T3（乱序回复）**：R2 的成功回复先回来，`MatchIndex` 更新为 **5**；
   - **T4**：迟到的 R1 的成功回复后回来（`newMatch = 3`）。如果不判断 `newMatch > MatchIndex`，就会把已经确认的 `5` **倒退回 `3`**！
   - 同一个任期内，`MatchIndex` 只能单调递增，不能倒退。
3. **顺带区分：快速回退 vs 快照（`InstallSnapshot`）的触发时机**
   - **快速回退**：Leader 手里**还有** Follower 缺的旧日志 → Follower 返回 `ConflictTerm=-1, ConflictIndex=len(n.Log)`，Leader 一步把 `NextIndex` 跳到 `len(n.Log)`，下一轮用 `AppendEntries` 批量补齐。
   - **快照（`InstallSnapshot`）**：只有当 Leader 已经做过日志压缩、把 Follower 需要的旧日志**彻底删掉了**（`nextIndex <= lastIncludedIndex`）时，才发快照。

### 标准答案
1. 等 RPC 回复期间 Leader 可能又追加了新日志，必须按本次实际发送的范围 `args.PrevLogIndex + len(args.Entries)` 更新，不能用 `len(n.Log)-1`，否则会误判多数派并提前错误提交。
2. 网络回复可能乱序，必须加 `if newMatch > n.MatchIndex[peer]` 保证 `MatchIndex` 单调不减，防止旧回复把进度拉回去。

> **一句话记忆**：发了多少认多少，乱序回复不倒退。

---

## 条目 13：为什么不直接写 `(*Node).String()`，而要多建一个无锁的 `NodeState`？

**原题（对应 `raft.go` `NodeState` / `Snapshot()` / `stateLocked()`）：**
为什么不直接给 `*Node` 实现 `String()` 并在里面加 `n.mu.Lock()`，而要专门拆出一个不带锁的 `NodeState`？

### 解题过程
1. **记住 Go 互斥锁的关键特性：`sync.Mutex` 是不可重入锁（Non-reentrant）**
   - 不同于 Java 的 `synchronized` / `ReentrantLock`，Go 的 `sync.Mutex` **不记录持有者的协程身份**。
   - **同一个协程**在已经持有 `n.mu` 的情况下，如果再次调用 `n.mu.Lock()`，会**自己卡死等自己解锁 → 立即自死锁（Self-Deadlock）**！
2. **还原最容易踩的“打日志自死锁”坑**：
   - 假设给 `*Node` 写了 `func (n *Node) String() string { n.mu.Lock(); defer n.mu.Unlock(); ... }`；
   - 调试时你在 `HandleRequestVote()` 里（此时已经持有了 `n.mu`）随手加了一句 `fmt.Println("收到投票:", n)`；
   - `fmt.Println` 会自动调用 `n.String()` → 再次尝试 `n.mu.Lock()` → **程序当场死锁**！
3. **`NodeState` + `Snapshot()` 怎么根治这个问题**：
   - 锁外要看状态：调 `n.Snapshot()`（内部加锁取只读拷贝，立刻解锁）。
   - 锁内要记状态：调 `n.stateLocked()`（不加锁组装只读拷贝，解锁后再打印）。
   - `NodeState` 是纯值类型且不带锁，之后怎么传递、怎么打印都绝对安全。

### 标准答案
Go 的 `sync.Mutex` **不可重入**。如果给 `*Node` 写带锁的 `String()`，一旦在持锁函数里打印 `n` 就会触发同协程二次加锁而**自死锁**。拆出不带锁的只读值快照 `NodeState` 后，锁内取快照、锁外打印，彻底杜绝此类死锁，也避免了持锁做格式化/IO。

> **一句话记忆**：Go 的锁不可重入，持锁打印会自杀；快照拷贝带出来，锁外打印最安全。

---

## 条目 14：为什么 `Node` 的方法必须用指针接收者 `*Node`，绝对不能用值接收者 `Node`？

**原题（对应 `raft.go` `Node`）：**
`NodeState.String()` 用值接收者没问题，为什么 `Node` 的方法必须全部使用指针接收者 `*Node`？（你已经想到了“会复制锁”，这里把完整后果补全。）

### 解题过程
1. **Go 的值传递本质**：
   - 使用值接收者 `func (n Node) Foo()` 时，每次调用都会把整个 `Node` 结构体**按字节完整拷贝一份副本**传进函数。
2. **拷贝 `Node` 会引发两大灾难**：
   - **灾难 1：修改全部无效**：方法里改的 `n.CurrentTerm`、`n.Role`、`n.VotedFor` 全是副本上的字段，函数一返回副本就销毁，原 `Node` 纹丝未动。
   - **灾难 2：拷贝 `sync.Mutex` 会让锁彻底失效甚至直接死锁**：
     - `sync.Mutex` 底层包含一个表示锁状态的字段 `state`（0=未锁，1=已锁）。
     - 如果拷贝时原锁处于**未锁**状态：副本拿到一把全新的独立锁，每个协程各锁各的副本，**互斥保护彻底失效**；
     - 如果拷贝瞬间原锁刚好处于**已锁**状态：副本一出生就带着“已锁”标记，但原协程之后解锁的是原锁，**永远没人给这个副本解锁** → 副本一旦调用 `Lock()` 直接**永久死锁**！
3. **Go 官方规范（`go vet` 的 `copylocks` 检查）**：
   - 凡是包含 `sync.Mutex`、`sync.RWMutex`、`sync.Once`、`sync.WaitGroup` 等同步原语的结构体，**首次使用后严禁值拷贝**，所有方法都必须使用指针接收者，传参也必须传指针 `*Node`。

### 标准答案
值接收者会按字节拷贝整个 `Node`：一方面导致对字段的修改无法作用到原对象，另一方面会**非法拷贝内部的 `sync.Mutex` / `sync.Once`**——拷贝未锁状态会让互斥失效，拷贝已锁状态会直接导致永久死锁。因此含 `sync` 同步原语的结构体必须始终使用指针接收者 `*Node`（`go vet` 也会专门检查并报错）。

> **一句话记忆**：结构体里只要带了 `sync.*`（锁/Once/WaitGroup），永远传指针，绝不值拷贝。

---

## 附：主干答对但值得记住的补充细节

### 补充 A：旧 Leader 发现更大任期退位时，除了改 `CurrentTerm` 和 `Role` 还要做什么？（Q3-2）
对应 `election.go` 的 `stepDownLocked`：
1. **必须清空 `VotedFor = -1`**：进入新任期后，旧任期的投票记录必须作废，否则本任期无法投票。
2. **必须重置选举计时器 `resetTimeLocked()`**：节点当 Leader 期间不会刷新 `VoteDDL`，早就过期了；退位时不重置的话，10ms 后 `ticker` 醒来就会立刻超时发起无谓的选举。

### 补充 B：发 `RequestVote` 解锁后回来重新加锁，为什么必须再检查 `n.Role != Candidate || n.CurrentTerm != term`？（Q4-2）
解锁等回复的空窗期里，可能发生了 **3 种变化**（任一种都会让这封回复沦为过期回复）：
1. **别人已经当选**：期间收到合法心跳或更大任期，自己已退回 `Follower`（`n.Role != Candidate`）。
2. **自己已经当选**（如 5 节点集群）：前两张赞成票已经先到让你变成 `Leader`，第 3 张票晚到时若不拦住，会重复触发 `becomeLeaderLocked()` 和重复启动心跳协程。
3. **自己已经开启下一任期**：本轮拉票超时未选出，`ticker` 已经把 `CurrentTerm` 加 1 进入下一届选举，绝不能把旧任期残余的赞成票算进新任期。
