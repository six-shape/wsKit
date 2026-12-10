// 本文件负责频道基础原语：Channel / channelStore 及其成员与元数据操作。
// Server 的频道管理 API（创建/加入/离开/销毁/查询）见 server.go。

package server

import (
	"errors"
	"sync"
)

// 频道相关错误。
var (
	// ErrChannelExists 频道已存在。
	ErrChannelExists = errors.New("ws: channel already exists")
	// ErrChannelNotFound 频道不存在。
	ErrChannelNotFound = errors.New("ws: channel not found")
)

// Channel 频道基础原语：只维护成员与业务自定义 Meta，不做人数/性质/生命周期约束。
type Channel struct {
	ID string // 频道 ID

	mu      sync.RWMutex        // 保护 meta/members
	meta    map[string]any      // 业务自定义元数据
	members map[string]*Session // SessionID -> 成员
}

// newChannel 创建频道并复制初始 Meta。
func newChannel(id string, meta map[string]any) *Channel {
	m := make(map[string]any, len(meta))
	for k, v := range meta {
		m[k] = v
	}
	return &Channel{
		ID:      id,
		meta:    m,
		members: make(map[string]*Session),
	}
}

// Meta 返回 Meta 快照。
func (c *Channel) Meta() map[string]any {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]any, len(c.meta))
	for k, v := range c.meta {
		out[k] = v
	}
	return out
}

// snapshotMembers 返回成员快照。
func (c *Channel) snapshotMembers() []*Session {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*Session, 0, len(c.members))
	for _, s := range c.members {
		out = append(out, s)
	}
	return out
}

// channelStore 频道存储，按频道 ID 索引。
type channelStore struct {
	mu       sync.RWMutex        // 保护 channels
	channels map[string]*Channel // 频道 ID -> 频道
}

// newChannelStore 创建空频道存储。
func newChannelStore() *channelStore {
	return &channelStore{channels: make(map[string]*Channel)}
}

// get 按频道 ID 查找频道。
func (st *channelStore) get(id string) (*Channel, bool) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	c, ok := st.channels[id]
	return c, ok
}
