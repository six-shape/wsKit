// 本文件负责会话索引：维护 SessionID 与 UID 双索引，支持按 ID 查找与会话快照。

package server

import "sync"

// registry 维护 SessionID 与 UID 双索引。
type registry struct {
	mu        sync.RWMutex                   // 保护 bySession/uidIndex
	bySession map[string]*Session            // SessionID -> 会话
	uidIndex  map[string]map[string]*Session // UID -> (SessionID -> 会话)
}

// newRegistry 创建空索引。
func newRegistry() *registry {
	return &registry{
		bySession: make(map[string]*Session),
		uidIndex:  make(map[string]map[string]*Session),
	}
}

// add 注册会话；超过 limit 返回 false。limit<=0 表示不限制。
func (r *registry) add(s *Session, limit int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if limit > 0 && len(r.bySession) >= limit {
		return false
	}
	r.bySession[s.ID()] = s
	if uid := s.UID(); uid != "" {
		r.addUIDLocked(uid, s)
	}
	return true
}

// addUIDLocked 在已持锁状态下补充 UID 索引。
func (r *registry) addUIDLocked(uid string, s *Session) {
	m := r.uidIndex[uid]
	if m == nil {
		m = make(map[string]*Session)
		r.uidIndex[uid] = m
	}
	m[s.ID()] = s
}

// remove 移除会话（同时清理 UID 索引）。
func (r *registry) remove(s *Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.bySession, s.ID())
	if uid := s.UID(); uid != "" {
		if m := r.uidIndex[uid]; m != nil {
			delete(m, s.ID())
			if len(m) == 0 {
				delete(r.uidIndex, uid)
			}
		}
	}
}

// moveToUID 补充会话的 UID 索引。
func (r *registry) moveToUID(s *Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if uid := s.UID(); uid != "" {
		r.addUIDLocked(uid, s)
	}
}

// moveToSession 从旧 UID 索引移除（会话解绑登录时调用）。
func (r *registry) moveToSession(s *Session, oldUID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if oldUID == "" {
		return
	}
	if m := r.uidIndex[oldUID]; m != nil {
		delete(m, s.ID())
		if len(m) == 0 {
			delete(r.uidIndex, oldUID)
		}
	}
}

// get 按 SessionID 查找会话。
func (r *registry) get(id string) (*Session, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.bySession[id]
	return s, ok
}

// byUID 返回某 UID 的全部连接快照。
func (r *registry) byUID(uid string) []*Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	m := r.uidIndex[uid]
	out := make([]*Session, 0, len(m))
	for _, s := range m {
		out = append(out, s)
	}
	return out
}

// count 返回当前会话数。
func (r *registry) count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.bySession)
}

// all 返回全部会话快照。
func (r *registry) all() []*Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Session, 0, len(r.bySession))
	for _, s := range r.bySession {
		out = append(out, s)
	}
	return out
}
