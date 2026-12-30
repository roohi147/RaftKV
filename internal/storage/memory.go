package storage

import (
	"errors"
	"sort"
	"strings"
	"sync"
)

const (
	cowMaxItems = 31 // 2*t - 1 for t = 16
	cowMinItems = 15 // t - 1
)

type cowItem struct {
	key string
	val []byte
}

type cowNode struct {
	gen      uint64
	items    []cowItem
	children []*cowNode
}

func (n *cowNode) cloneWithGen(gen uint64) *cowNode {
	if n == nil {
		return nil
	}
	cp := &cowNode{
		gen:   gen,
		items: make([]cowItem, len(n.items), cap(n.items)),
	}
	copy(cp.items, n.items)
	if len(n.children) > 0 {
		cp.children = make([]*cowNode, len(n.children), cap(n.children))
		copy(cp.children, n.children)
	}
	return cp
}

type cowTree struct {
	gen   uint64
	root  *cowNode
	count int
}

func (t *cowTree) ensureMutable(n *cowNode) *cowNode {
	if n == nil {
		return &cowNode{gen: t.gen}
	}
	if n.gen == t.gen {
		return n
	}
	return n.cloneWithGen(t.gen)
}

func (t *cowTree) get(key string) ([]byte, bool) {
	n := t.root
	for n != nil {
		idx := sort.Search(len(n.items), func(i int) bool {
			return n.items[i].key >= key
		})
		if idx < len(n.items) && n.items[idx].key == key {
			return cloneBytes(n.items[idx].val), true
		}
		if len(n.children) == 0 {
			return nil, false
		}
		n = n.children[idx]
	}
	return nil, false
}

func (t *cowTree) set(key string, val []byte) {
	v := cloneBytes(val)
	if t.root == nil {
		t.root = &cowNode{
			gen:   t.gen,
			items: []cowItem{{key: key, val: v}},
		}
		t.count = 1
		return
	}
	t.root = t.ensureMutable(t.root)
	if len(t.root.items) == cowMaxItems {
		oldRoot := t.root
		t.root = &cowNode{
			gen:      t.gen,
			children: []*cowNode{oldRoot},
		}
		t.splitChild(t.root, 0)
	}
	if t.insertNonFull(t.root, key, v) {
		t.count++
	}
}

func (t *cowTree) splitChild(parent *cowNode, idx int) {
	child := t.ensureMutable(parent.children[idx])
	parent.children[idx] = child

	mid := len(child.items) / 2
	midItem := child.items[mid]

	right := &cowNode{
		gen:   t.gen,
		items: append([]cowItem(nil), child.items[mid+1:]...),
	}
	child.items = append([]cowItem(nil), child.items[:mid]...)

	if len(child.children) > 0 {
		right.children = append([]*cowNode(nil), child.children[mid+1:]...)
		child.children = append([]*cowNode(nil), child.children[:mid+1]...)
	}

	parent.items = append(parent.items, cowItem{})
	copy(parent.items[idx+1:], parent.items[idx:])
	parent.items[idx] = midItem

	parent.children = append(parent.children, nil)
	copy(parent.children[idx+2:], parent.children[idx+1:])
	parent.children[idx+1] = right
}

func (t *cowTree) insertNonFull(n *cowNode, key string, val []byte) bool {
	idx := sort.Search(len(n.items), func(i int) bool {
		return n.items[i].key >= key
	})
	if idx < len(n.items) && n.items[idx].key == key {
		n.items[idx].val = val
		return false
	}
	if len(n.children) == 0 {
		n.items = append(n.items, cowItem{})
		copy(n.items[idx+1:], n.items[idx:])
		n.items[idx] = cowItem{key: key, val: val}
		return true
	}

	child := t.ensureMutable(n.children[idx])
	n.children[idx] = child
	if len(child.items) == cowMaxItems {
		t.splitChild(n, idx)
		if key == n.items[idx].key {
			n.items[idx].val = val
			return false
		}
		if key > n.items[idx].key {
			idx++
			child = t.ensureMutable(n.children[idx])
			n.children[idx] = child
		}
	}
	return t.insertNonFull(child, key, val)
}

func (t *cowTree) delete(key string) {
	if t.root == nil {
		return
	}
	t.root = t.ensureMutable(t.root)
	removed := t.deleteFrom(t.root, key)
	if removed {
		t.count--
		if len(t.root.items) == 0 {
			if len(t.root.children) == 0 {
				t.root = nil
			} else {
				t.root = t.ensureMutable(t.root.children[0])
			}
		}
	}
}

func (t *cowTree) deleteFrom(n *cowNode, key string) bool {
	idx := sort.Search(len(n.items), func(i int) bool {
		return n.items[i].key >= key
	})
	if idx < len(n.items) && n.items[idx].key == key {
		if len(n.children) == 0 {
			copy(n.items[idx:], n.items[idx+1:])
			n.items[len(n.items)-1] = cowItem{}
			n.items = n.items[:len(n.items)-1]
			return true
		}
		return t.deleteFromInternal(n, idx)
	}
	if len(n.children) == 0 {
		return false
	}
	child := t.ensureChildHasEnough(n, idx)
	// Child index may shift if idx merged with left sibling.
	if idx > len(n.items) {
		idx = len(n.items)
		child = t.ensureMutable(n.children[idx])
		n.children[idx] = child
	}
	return t.deleteFrom(child, key)
}

func (t *cowTree) deleteFromInternal(n *cowNode, idx int) bool {
	key := n.items[idx].key
	if len(n.children[idx].items) > cowMinItems {
		n.children[idx] = t.ensureMutable(n.children[idx])
		pred := t.predecessor(n.children[idx])
		n.items[idx] = pred
		return t.deleteFrom(n.children[idx], pred.key)
	}
	if len(n.children[idx+1].items) > cowMinItems {
		n.children[idx+1] = t.ensureMutable(n.children[idx+1])
		succ := t.successor(n.children[idx+1])
		n.items[idx] = succ
		return t.deleteFrom(n.children[idx+1], succ.key)
	}
	merged := t.mergeChildren(n, idx)
	return t.deleteFrom(merged, key)
}

func (t *cowTree) predecessor(n *cowNode) cowItem {
	for len(n.children) > 0 {
		n = n.children[len(n.children)-1]
	}
	return n.items[len(n.items)-1]
}

func (t *cowTree) successor(n *cowNode) cowItem {
	for len(n.children) > 0 {
		n = n.children[0]
	}
	return n.items[0]
}

func (t *cowTree) ensureChildHasEnough(n *cowNode, idx int) *cowNode {
	child := t.ensureMutable(n.children[idx])
	n.children[idx] = child
	if len(child.items) > cowMinItems {
		return child
	}
	if idx > 0 && len(n.children[idx-1].items) > cowMinItems {
		t.borrowFromLeft(n, idx)
		return n.children[idx]
	}
	if idx < len(n.children)-1 && len(n.children[idx+1].items) > cowMinItems {
		t.borrowFromRight(n, idx)
		return n.children[idx]
	}
	if idx < len(n.children)-1 {
		return t.mergeChildren(n, idx)
	}
	return t.mergeChildren(n, idx-1)
}

func (t *cowTree) borrowFromLeft(n *cowNode, idx int) {
	child := t.ensureMutable(n.children[idx])
	left := t.ensureMutable(n.children[idx-1])
	n.children[idx] = child
	n.children[idx-1] = left

	child.items = append([]cowItem{n.items[idx-1]}, child.items...)
	n.items[idx-1] = left.items[len(left.items)-1]
	left.items[len(left.items)-1] = cowItem{}
	left.items = left.items[:len(left.items)-1]

	if len(left.children) > 0 {
		child.children = append([]*cowNode{left.children[len(left.children)-1]}, child.children...)
		left.children[len(left.children)-1] = nil
		left.children = left.children[:len(left.children)-1]
	}
}

func (t *cowTree) borrowFromRight(n *cowNode, idx int) {
	child := t.ensureMutable(n.children[idx])
	right := t.ensureMutable(n.children[idx+1])
	n.children[idx] = child
	n.children[idx+1] = right

	child.items = append(child.items, n.items[idx])
	n.items[idx] = right.items[0]
	copy(right.items[0:], right.items[1:])
	right.items[len(right.items)-1] = cowItem{}
	right.items = right.items[:len(right.items)-1]

	if len(right.children) > 0 {
		child.children = append(child.children, right.children[0])
		copy(right.children[0:], right.children[1:])
		right.children[len(right.children)-1] = nil
		right.children = right.children[:len(right.children)-1]
	}
}

func (t *cowTree) mergeChildren(n *cowNode, idx int) *cowNode {
	left := t.ensureMutable(n.children[idx])
	right := t.ensureMutable(n.children[idx+1])
	n.children[idx] = left

	left.items = append(left.items, n.items[idx])
	left.items = append(left.items, right.items...)
	if len(right.children) > 0 {
		left.children = append(left.children, right.children...)
	}

	copy(n.items[idx:], n.items[idx+1:])
	n.items[len(n.items)-1] = cowItem{}
	n.items = n.items[:len(n.items)-1]

	copy(n.children[idx+1:], n.children[idx+2:])
	n.children[len(n.children)-1] = nil
	n.children = n.children[:len(n.children)-1]
	return left
}

func (t *cowTree) cloneForRead() *cowTree {
	t.gen++
	return &cowTree{
		gen:   t.gen,
		root:  t.root,
		count: t.count,
	}
}

type cowCursorFrame struct {
	node *cowNode
	idx  int
}

type cowIterator struct {
	root    *cowNode
	start   string
	end     string
	reverse bool
	stack   []cowCursorFrame
	started bool
	closed  bool
	cur     cowItem
}

func newCOWIterator(root *cowNode, start, end string, reverse bool) *cowIterator {
	return &cowIterator{
		root:    root,
		start:   start,
		end:     end,
		reverse: reverse,
	}
}

func (it *cowIterator) Next() bool {
	if it.closed || it.root == nil {
		return false
	}
	if !it.started {
		it.started = true
		if it.end != "" && strings.Compare(it.start, it.end) >= 0 {
			return false
		}
		if !it.reverse {
			it.seekForward(it.start)
		} else {
			it.seekReverse(it.end)
		}
	}
	if !it.reverse {
		return it.nextForward()
	}
	return it.nextReverse()
}

func (it *cowIterator) seekForward(target string) {
	n := it.root
	for n != nil {
		idx := sort.Search(len(n.items), func(i int) bool {
			return n.items[i].key >= target
		})
		it.stack = append(it.stack, cowCursorFrame{node: n, idx: idx})
		if len(n.children) == 0 {
			break
		}
		n = n.children[idx]
	}
}

func (it *cowIterator) nextForward() bool {
	for len(it.stack) > 0 {
		top := &it.stack[len(it.stack)-1]
		if top.idx >= len(top.node.items) {
			it.stack = it.stack[:len(it.stack)-1]
			continue
		}
		item := top.node.items[top.idx]
		top.idx++
		if len(top.node.children) > 0 {
			// Descend into the right subtree of item so subsequent calls emit it next.
			n := top.node.children[top.idx]
			for n != nil {
				it.stack = append(it.stack, cowCursorFrame{node: n, idx: 0})
				if len(n.children) == 0 {
					break
				}
				n = n.children[0]
			}
		}
		if it.end != "" && item.key >= it.end {
			it.stack = nil
			return false
		}
		it.cur = item
		return true
	}
	return false
}

func (it *cowIterator) seekReverse(endExclusive string) {
	n := it.root
	for n != nil {
		var idx int
		if endExclusive == "" {
			idx = len(n.items)
		} else {
			idx = sort.Search(len(n.items), func(i int) bool {
				return n.items[i].key >= endExclusive
			})
		}
		it.stack = append(it.stack, cowCursorFrame{node: n, idx: idx - 1})
		if len(n.children) == 0 {
			break
		}
		n = n.children[idx]
	}
}

func (it *cowIterator) nextReverse() bool {
	for len(it.stack) > 0 {
		top := &it.stack[len(it.stack)-1]
		if top.idx < 0 {
			it.stack = it.stack[:len(it.stack)-1]
			continue
		}
		item := top.node.items[top.idx]
		childIdx := top.idx
		top.idx--
		if len(top.node.children) > 0 {
			n := top.node.children[childIdx]
			for n != nil {
				it.stack = append(it.stack, cowCursorFrame{node: n, idx: len(n.items) - 1})
				if len(n.children) == 0 {
					break
				}
				n = n.children[len(n.children)-1]
			}
		}
		if it.start != "" && item.key < it.start {
			it.stack = nil
			return false
		}
		it.cur = item
		return true
	}
	return false
}

func (it *cowIterator) Key() string   { return it.cur.key }
func (it *cowIterator) Value() []byte { return cloneBytes(it.cur.val) }
func (it *cowIterator) Err() error    { return nil }
func (it *cowIterator) Close() error {
	it.closed = true
	it.stack = nil
	return nil
}

// MemoryEngine implements Engine with ordered copy-on-write B-trees so snapshots
// capture consistent O(1) views without blocking concurrent mutations.
type MemoryEngine struct {
	mu     sync.RWMutex
	closed bool
	user   cowTree
	sys    cowTree
}

// NewMemoryEngine creates an empty MemoryEngine.
func NewMemoryEngine() *MemoryEngine {
	return &MemoryEngine{}
}

// Put stores key -> value in the user keyspace.
func (m *MemoryEngine) Put(key string, value []byte) error {
	if key == "" {
		return ErrInvalidKey
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	m.user.set(key, value)
	return nil
}

// Get retrieves key from the user keyspace.
func (m *MemoryEngine) Get(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, ErrInvalidKey
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, false, ErrClosed
	}
	v, ok := m.user.get(key)
	return v, ok, nil
}

// Delete removes key from the user keyspace.
func (m *MemoryEngine) Delete(key string) error {
	if key == "" {
		return ErrInvalidKey
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	m.user.delete(key)
	return nil
}

// Scan returns ordered KV pairs in [start, end) up to limit (all when limit <= 0).
func (m *MemoryEngine) Scan(start, end string, limit int) ([]KVPair, error) {
	res, err := m.ScanOpts(ScanOptions{Start: start, End: end, Limit: limit})
	if err != nil {
		return nil, err
	}
	return res.Items, nil
}

// ScanOpts executes an ordered range, prefix, reverse, or paginated scan.
func (m *MemoryEngine) ScanOpts(opts ScanOptions) (res ScanResult, retErr error) {
	snap, err := m.Snapshot()
	if err != nil {
		return ScanResult{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, snap.Release())
	}()
	return ScanSnapshotWithOpts(snap, opts)
}

// ApplyBatch executes all WriteOps atomically under a single engine lock.
func (m *MemoryEngine) ApplyBatch(ops []WriteOp) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	for _, op := range ops {
		if op.Key == "" {
			return ErrInvalidKey
		}
	}
	for _, op := range ops {
		tree := &m.user
		if op.System {
			tree = &m.sys
		}
		if op.Delete {
			tree.delete(op.Key)
		} else {
			tree.set(op.Key, op.Value)
		}
	}
	return nil
}

// GetSystem retrieves a key from the internal system namespace.
func (m *MemoryEngine) GetSystem(key string) ([]byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, false, ErrClosed
	}
	v, ok := m.sys.get(key)
	return v, ok, nil
}

// ScanSystem returns all system-namespace pairs matching prefix in sorted order.
func (m *MemoryEngine) ScanSystem(prefix string) (out []KVPair, retErr error) {
	snap, err := m.Snapshot()
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, snap.Release())
	}()
	it, err := snap.NewSystemIterator(prefix)
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, it.Close())
	}()
	for it.Next() {
		out = append(out, KVPair{Key: it.Key(), Value: it.Value()})
	}
	return out, it.Err()
}

// ReplaceAll atomically replaces all user and system entries.
func (m *MemoryEngine) ReplaceAll(userEntries, systemEntries []KVPair) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	var newUser, newSys cowTree
	for _, kv := range userEntries {
		newUser.set(kv.Key, kv.Value)
	}
	for _, kv := range systemEntries {
		newSys.set(kv.Key, kv.Value)
	}
	m.user = newUser
	m.sys = newSys
	return nil
}

// Snapshot returns an O(1) immutable copy-on-write snapshot view.
func (m *MemoryEngine) Snapshot() (StorageSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrClosed
	}
	return &memorySnapshot{
		user: m.user.cloneForRead(),
		sys:  m.sys.cloneForRead(),
	}, nil
}

// Compact is a no-op for MemoryEngine.
func (m *MemoryEngine) Compact() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrClosed
	}
	return nil
}

// Stats reports current MemoryEngine key counts.
func (m *MemoryEngine) Stats() EngineStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return EngineStats{
		Engine:     "memory",
		KeysApprox: uint64(max(0, m.user.count)),
	}
}

// Close marks the MemoryEngine closed.
func (m *MemoryEngine) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

type memorySnapshot struct {
	user     *cowTree
	sys      *cowTree
	released bool
	mu       sync.Mutex
}

func (s *memorySnapshot) Get(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, ErrInvalidKey
	}
	s.mu.Lock()
	released := s.released
	s.mu.Unlock()
	if released {
		return nil, false, ErrClosed
	}
	v, ok := s.user.get(key)
	return v, ok, nil
}

func (s *memorySnapshot) GetSystem(key string) ([]byte, bool, error) {
	s.mu.Lock()
	released := s.released
	s.mu.Unlock()
	if released {
		return nil, false, ErrClosed
	}
	v, ok := s.sys.get(key)
	return v, ok, nil
}

func (s *memorySnapshot) Scan(start, end string, limit int) ([]KVPair, error) {
	res, err := ScanSnapshotWithOpts(s, ScanOptions{Start: start, End: end, Limit: limit})
	if err != nil {
		return nil, err
	}
	return res.Items, nil
}

func (s *memorySnapshot) NewIterator(start, end string, reverse bool) (Iterator, error) {
	s.mu.Lock()
	released := s.released
	s.mu.Unlock()
	if released {
		return nil, ErrClosed
	}
	return newCOWIterator(s.user.root, start, end, reverse), nil
}

func (s *memorySnapshot) NewSystemIterator(prefix string) (Iterator, error) {
	s.mu.Lock()
	released := s.released
	s.mu.Unlock()
	if released {
		return nil, ErrClosed
	}
	return newCOWIterator(s.sys.root, prefix, PrefixEnd(prefix), false), nil
}

func (s *memorySnapshot) Release() error {
	s.mu.Lock()
	s.released = true
	s.mu.Unlock()
	return nil
}

// ScanSnapshotWithOpts iterates snap in bounded deterministic order without loading the entire dataset.
func ScanSnapshotWithOpts(snap StorageSnapshot, opts ScanOptions) (out ScanResult, retErr error) {
	start, end, valid := NormalizeScanRange(opts)
	if !valid {
		return ScanResult{}, nil
	}
	it, err := snap.NewIterator(start, end, opts.Reverse)
	if err != nil {
		return ScanResult{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, it.Close())
	}()

	totalBytes := 0
	for it.Next() {
		if opts.Limit > 0 && len(out.Items) >= opts.Limit {
			out.HasMore = true
			break
		}
		k := it.Key()
		v := it.Value()
		entryBytes := len(k) + len(v)
		if opts.MaxBytes > 0 && len(out.Items) > 0 && totalBytes+entryBytes > opts.MaxBytes {
			out.HasMore = true
			break
		}
		out.Items = append(out.Items, KVPair{Key: k, Value: v})
		totalBytes += entryBytes
	}
	if err := it.Err(); err != nil {
		return ScanResult{}, errors.Join(err, it.Close())
	}
	if out.HasMore && len(out.Items) > 0 {
		out.NextCursor = out.Items[len(out.Items)-1].Key
	}
	return out, nil
}
