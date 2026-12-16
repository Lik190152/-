package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// ==========================================
// 持久化抽象（对应论文 Figure 2 Persistent state）
// ==========================================

// Persister 定义 Raft 持久状态的读写接口。
// 对应论文要求：CurrentTerm、VotedFor、Log 在回复任何 RPC 前必须落盘。
type Persister interface {
	SaveRaftState(data []byte) error
	ReadRaftState() ([]byte, error)
}

// persistentState 是节点需要持久化的三个核心字段。
type persistentState struct {
	CurrentTerm int        `json:"current_term"`
	VotedFor    int        `json:"voted_for"`
	Log         []LogEntry `json:"log"`
}

// ---------- 1. 内存版 Persister（用于单元测试与高频崩溃压测） ----------

// MemoryPersister 在内存中模拟稳定存储，并发安全且每次读写均返回独立拷贝。
type MemoryPersister struct {
	mu    sync.RWMutex
	state []byte
}

// NewMemoryPersister 创建一个空的内存持久化器。
func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{}
}

// SaveRaftState 保存编码后的 Raft 持久状态。
func (p *MemoryPersister) SaveRaftState(data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = append([]byte(nil), data...)
	return nil
}

// ReadRaftState 读取已保存的 Raft 持久状态；首次启动时返回 nil。
func (p *MemoryPersister) ReadRaftState() ([]byte, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.state) == 0 {
		return nil, nil
	}
	return append([]byte(nil), p.state...), nil
}

// ---------- 2. 文件版 Persister（真实落盘，写临时文件后原子替换） ----------

// FilePersister 将 Raft 持久状态以 JSON 文件形式保存到本地磁盘。
type FilePersister struct {
	mu   sync.Mutex
	path string
}

// NewFilePersister 创建一个指向指定路径的文件持久化器。
func NewFilePersister(path string) *FilePersister {
	return &FilePersister{path: path}
}

// SaveRaftState 先写同目录临时文件并 Sync，再原子重命名覆盖目标文件，避免半写损坏。
func (p *FilePersister) SaveRaftState(data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	dir := filepath.Dir(p.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create persist dir %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".raft-state-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp state file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state file: %w", err)
	}
	if err := os.Rename(tmpPath, p.path); err != nil {
		return fmt.Errorf("replace state file %q: %w", p.path, err)
	}
	cleanup = false
	return nil
}

// ReadRaftState 从磁盘读取 Raft 持久状态；文件不存在（首次启动）时返回 nil, nil。
func (p *FilePersister) ReadRaftState() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	data, err := os.ReadFile(p.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read state file %q: %w", p.path, err)
	}
	return data, nil
}

// ---------- Node 上的持久化读写方法 ----------

// persistLocked 将 CurrentTerm、VotedFor、Log 序列化并写入 Persister。
// 调用方必须已持有 n.mu。
func (n *Node) persistLocked() {
	if n.persister == nil {
		return
	}
	st := persistentState{
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		Log:         n.Log,
	}
	data, err := json.Marshal(st)
	if err != nil {
		panic(fmt.Sprintf("node %d marshal raft state failed: %v", n.ID, err))
	}
	if err := n.persister.SaveRaftState(data); err != nil {
		panic(fmt.Sprintf("node %d persist raft state failed: %v", n.ID, err))
	}
}

// readPersistLocked 在节点启动时从 Persister 恢复持久状态。
// 调用方必须已持有 n.mu（或在构造阶段无并发访问时调用）。
func (n *Node) readPersistLocked() {
	if n.persister == nil {
		return
	}
	data, err := n.persister.ReadRaftState()
	if err != nil {
		panic(fmt.Sprintf("node %d read raft state failed: %v", n.ID, err))
	}
	if len(data) == 0 {
		return
	}

	var st persistentState
	if err := json.Unmarshal(data, &st); err != nil {
		panic(fmt.Sprintf("node %d unmarshal raft state failed: %v", n.ID, err))
	}

	n.CurrentTerm = st.CurrentTerm
	n.VotedFor = st.VotedFor
	if len(st.Log) > 0 {
		n.Log = st.Log
	} else {
		n.Log = []LogEntry{{Term: 0}}
	}
}
