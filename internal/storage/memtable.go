package storage

import (
	"bytes"
	"math/rand/v2"
	"sync"
)

const memMaxHeight = 12

type skipNode struct {
	entry internalEntry
	next  [memMaxHeight]*skipNode
}

// memtable is an ordered in-memory skiplist sorted by (rawKey ASC, seq DESC).
type memtable struct {
	mu          sync.RWMutex
	head        *skipNode
	height      int
	count       int
	approxBytes int64
	walNum      uint64
	maxSeq      uint64
	rng         *rand.Rand
}

func newMemtable(walNum uint64, seed uint64) *memtable {
	if seed == 0 {
		seed = 0x517cc1b727220a95
	}
	return &memtable{
		head:   &skipNode{},
		height: 1,
		walNum: walNum,
		rng:    rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), //nolint:gosec // skiplist level RNG, not crypto
	}
}

func (m *memtable) randomHeight() int {
	h := 1
	for h < memMaxHeight && m.rng.IntN(4) == 0 {
		h++
	}
	return h
}

func (m *memtable) insertBatch(entries []internalEntry) {
	if len(entries) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, e := range entries {
		var prev [memMaxHeight]*skipNode
		cur := m.head
		for lvl := m.height - 1; lvl >= 0; lvl-- {
			for cur.next[lvl] != nil && compareInternal(cur.next[lvl].entry.rawKey, cur.next[lvl].entry.seq, e.rawKey, e.seq) < 0 {
				cur = cur.next[lvl]
			}
			prev[lvl] = cur
		}

		// Replace in place if identical (rawKey, seq) is replayed idempotently.
		if cur.next[0] != nil && compareInternal(cur.next[0].entry.rawKey, cur.next[0].entry.seq, e.rawKey, e.seq) == 0 {
			oldLen := len(cur.next[0].entry.value)
			cur.next[0].entry.kind = e.kind
			cur.next[0].entry.value = cloneBytesOrNil(e.value)
			m.approxBytes += int64(len(e.value)) - int64(oldLen)
			continue
		}

		h := m.randomHeight()
		if h > m.height {
			for lvl := m.height; lvl < h; lvl++ {
				prev[lvl] = m.head
			}
			m.height = h
		}
		node := &skipNode{
			entry: internalEntry{
				rawKey: cloneBytesOrNil(e.rawKey),
				seq:    e.seq,
				kind:   e.kind,
				value:  cloneBytesOrNil(e.value),
			},
		}
		for lvl := range h {
			node.next[lvl] = prev[lvl].next[lvl]
			prev[lvl].next[lvl] = node
		}
		m.count++
		m.approxBytes += int64(len(node.entry.rawKey) + len(node.entry.value) + 64)
		if e.seq > m.maxSeq {
			m.maxSeq = e.seq
		}
	}
}

func (m *memtable) get(rawKey []byte, readSeq uint64) (internalEntry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	cur := m.head
	for lvl := m.height - 1; lvl >= 0; lvl-- {
		for cur.next[lvl] != nil && compareInternal(cur.next[lvl].entry.rawKey, cur.next[lvl].entry.seq, rawKey, readSeq) < 0 {
			cur = cur.next[lvl]
		}
	}
	cur = cur.next[0]
	for cur != nil && bytes.Equal(cur.entry.rawKey, rawKey) {
		if cur.entry.seq <= readSeq {
			return internalEntry{
				rawKey: cur.entry.rawKey,
				seq:    cur.entry.seq,
				kind:   cur.entry.kind,
				value:  cloneBytesOrNil(cur.entry.value),
			}, true
		}
		cur = cur.next[0]
	}
	return internalEntry{}, false
}

func (m *memtable) stats() (count int, bytesApprox int64, maxSeq uint64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count, m.approxBytes, m.maxSeq
}

// snapshotEntries returns all entries matching bounds [startRaw, endRaw) in
// forward (rawKey ASC, seq DESC) order. Safe when m is immutable or called under read lock.
func (m *memtable) allEntries() []internalEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]internalEntry, 0, m.count)
	for cur := m.head.next[0]; cur != nil; cur = cur.next[0] {
		out = append(out, internalEntry{
			rawKey: cur.entry.rawKey,
			seq:    cur.entry.seq,
			kind:   cur.entry.kind,
			value:  cloneBytesOrNil(cur.entry.value),
		})
	}
	return out
}

type internalSourceIter interface {
	Next() bool
	Entry() internalEntry
	Err() error
	Close() error
}

// newMemtableIter returns an internal iterator over [startRaw, endRaw).
// In reverse mode it yields at most the newest visible entry (seq <= readSeq) per key
// in rawKey DESC order so multi-source reverse merging remains exact.
func (m *memtable) newIter(startRaw, endRaw []byte, readSeq uint64, reverse bool) internalSourceIter {
	if reverse {
		return newMemtableReverseIter(m, startRaw, endRaw, readSeq)
	}
	return &memtableForwardIter{
		m:        m,
		startRaw: startRaw,
		endRaw:   endRaw,
		readSeq:  readSeq,
	}
}

type memtableForwardIter struct {
	m        *memtable
	startRaw []byte
	endRaw   []byte
	readSeq  uint64
	started  bool
	cur      *skipNode
}

func (it *memtableForwardIter) Next() bool {
	it.m.mu.RLock()
	defer it.m.mu.RUnlock()

	var node *skipNode
	if !it.started {
		it.started = true
		cur := it.m.head
		for lvl := it.m.height - 1; lvl >= 0; lvl-- {
			for cur.next[lvl] != nil && bytes.Compare(cur.next[lvl].entry.rawKey, it.startRaw) < 0 {
				cur = cur.next[lvl]
			}
		}
		node = cur.next[0]
	} else if it.cur != nil {
		node = it.cur.next[0]
	}

	for node != nil {
		if len(it.endRaw) > 0 && bytes.Compare(node.entry.rawKey, it.endRaw) >= 0 {
			it.cur = nil
			return false
		}
		if node.entry.seq <= it.readSeq {
			it.cur = node
			return true
		}
		node = node.next[0]
	}
	it.cur = nil
	return false
}

func (it *memtableForwardIter) Entry() internalEntry {
	return it.cur.entry
}

func (it *memtableForwardIter) Err() error   { return nil }
func (it *memtableForwardIter) Close() error { it.cur = nil; return nil }

type sliceReverseIter struct {
	items []internalEntry
	idx   int
}

func newMemtableReverseIter(m *memtable, startRaw, endRaw []byte, readSeq uint64) internalSourceIter {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Collect the newest visible entry per distinct key within [startRaw, endRaw).
	cur := m.head
	for lvl := m.height - 1; lvl >= 0; lvl-- {
		for cur.next[lvl] != nil && bytes.Compare(cur.next[lvl].entry.rawKey, startRaw) < 0 {
			cur = cur.next[lvl]
		}
	}
	node := cur.next[0]
	var items []internalEntry
	var lastKey []byte
	for node != nil {
		if len(endRaw) > 0 && bytes.Compare(node.entry.rawKey, endRaw) >= 0 {
			break
		}
		if node.entry.seq <= readSeq && (lastKey == nil || !bytes.Equal(node.entry.rawKey, lastKey)) {
			items = append(items, internalEntry{
				rawKey: node.entry.rawKey,
				seq:    node.entry.seq,
				kind:   node.entry.kind,
				value:  cloneBytesOrNil(node.entry.value),
			})
			lastKey = node.entry.rawKey
		}
		node = node.next[0]
	}
	return &sliceReverseIter{items: items, idx: len(items)}
}

func (it *sliceReverseIter) Next() bool {
	if it.idx <= 0 {
		return false
	}
	it.idx--
	return true
}

func (it *sliceReverseIter) Entry() internalEntry { return it.items[it.idx] }
func (it *sliceReverseIter) Err() error           { return nil }
func (it *sliceReverseIter) Close() error         { it.items = nil; return nil }

func cloneBytesOrNil(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}
