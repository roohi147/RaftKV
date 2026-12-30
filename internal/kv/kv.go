package kv

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/storage"
)

const (
	// SessionTTL is the idle duration after which client dedup entries expire
	// deterministically based on replicated leader timestamps (§5.5).
	SessionTTL = time.Hour

	snapshotBodyMagic = "KVSM"
	snapshotBodyVer   = uint16(2)

	sysAppliedKey    = "__raft/applied"
	sysMembershipKey = "__raft/membership"
	sysDedupPrefix   = "__raft/dedup/"
)

var (
	// ErrInvalidCommand indicates malformed command bytes or invalid arguments.
	ErrInvalidCommand = errors.New("kv: invalid command")

	// ErrCorruptState indicates corrupt snapshot state-machine bytes.
	ErrCorruptState = errors.New("kv: corrupt snapshot state")
)

// CommandType identifies a replicated state-machine operation.
type CommandType uint8

const (
	// CmdPut inserts or overwrites a key-value pair.
	CmdPut CommandType = 1
	// CmdDelete removes a key if present.
	CmdDelete CommandType = 2
	// CmdCAS atomically compares and swaps a key's value.
	CmdCAS CommandType = 3
	// CmdNoOp is a leader no-op barrier entry.
	CmdNoOp CommandType = 4
	// CmdConfigChange carries a single-server membership transition.
	CmdConfigChange CommandType = 5
	// CmdTxn atomically checks conditions and applies multiple mutations.
	CmdTxn CommandType = 6
)

// TxnCompareTarget identifies the predicate evaluated by a TxnCondition.
type TxnCompareTarget uint8

const (
	// TxnCompareExists checks whether a key exists (or is absent).
	TxnCompareExists TxnCompareTarget = 1
	// TxnCompareValue checks whether a key exists with an exact expected byte value.
	TxnCompareValue TxnCompareTarget = 2
)

// TxnCondition specifies a single precondition inside an atomic multi-key transaction.
type TxnCondition struct {
	Key            string
	Target         TxnCompareTarget
	ExpectedExists bool
	ExpectedValue  []byte
}

// TxnOpType identifies a mutation inside an atomic transaction.
type TxnOpType uint8

const (
	// TxnOpPut inserts or overwrites a key inside a transaction.
	TxnOpPut TxnOpType = 1
	// TxnOpDelete deletes a key inside a transaction.
	TxnOpDelete TxnOpType = 2
)

// TxnOp describes a single Put or Delete mutation inside a transaction.
type TxnOp struct {
	Type  TxnOpType
	Key   string
	Value []byte
}

// ErrCode classifies deterministic state-machine execution errors.
type ErrCode uint8

const (
	// ErrCodeOK indicates successful execution (or deterministic CAS mismatch).
	ErrCodeOK ErrCode = 0
	// ErrCodeInvalidArg indicates an invalid key/argument inside a command.
	ErrCodeInvalidArg ErrCode = 1
	// ErrCodeStaleSeq indicates a client sequence number older than LastSeq.
	ErrCodeStaleSeq ErrCode = 2
)

// Command is a deterministic state-machine instruction replicated via Raft.
type Command struct {
	Type              CommandType
	ClientID          string
	Seq               uint64
	TimestampUnixNano int64
	Key               string
	Value             []byte
	ExpectedValue     []byte
	ExpectedPresent   bool
	ConfigData        []byte
	TxnConditions     []TxnCondition
	TxnOps            []TxnOp
}

// ApplyResult is the deterministic output of applying a Command.
type ApplyResult struct {
	ErrCode       ErrCode
	Deleted       bool
	CASMatched    bool
	KeyExists     bool
	CurrentValue  []byte
	Deduplicated  bool
	TxnSucceeded  bool
	TxnAppliedOps uint32
	TxnFailedKey  string
}

// DedupEntry caches the last sequence number and result for a client session.
type DedupEntry struct {
	LastSeq            uint64
	LastResult         ApplyResult
	LastActiveUnixNano int64
}

type dedupNode struct {
	clientID string
	entry    DedupEntry
	heapIdx  int
}

type dedupMinHeap []*dedupNode

func (h dedupMinHeap) Len() int { return len(h) }

func (h dedupMinHeap) Less(i, j int) bool {
	if h[i].entry.LastActiveUnixNano != h[j].entry.LastActiveUnixNano {
		return h[i].entry.LastActiveUnixNano < h[j].entry.LastActiveUnixNano
	}
	return h[i].clientID < h[j].clientID
}

func (h dedupMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}

func (h *dedupMinHeap) Push(x any) {
	n, ok := x.(*dedupNode)
	if !ok {
		return
	}
	n.heapIdx = len(*h)
	*h = append(*h, n)
}

func (h *dedupMinHeap) Pop() any {
	old := *h
	k := len(old)
	item := old[k-1]
	old[k-1] = nil
	item.heapIdx = -1
	*h = old[:k-1]
	return item
}

// Store is the deterministic KV state machine with pluggable storage.Engine
// persistence, client-session deduplication, and snapshot serialization.
type Store struct {
	mu           sync.RWMutex
	eng          storage.Engine
	dedup        map[string]*dedupNode
	expireHeap   dedupMinHeap
	membership   []snapshot.Member
	appliedIndex uint64
	appliedTerm  uint64
}

// NewStore creates an empty KV Store backed by an in-memory COW B-tree engine.
func NewStore() *Store {
	return &Store{
		eng:   storage.NewMemoryEngine(),
		dedup: make(map[string]*dedupNode),
	}
}

// NewStoreWithEngine wraps eng in a Store and recovers any persisted system
// metadata (applied index, membership, and client dedup sessions).
func NewStoreWithEngine(eng storage.Engine) (*Store, error) {
	if eng == nil {
		eng = storage.NewMemoryEngine()
	}
	s := &Store{
		eng:   eng,
		dedup: make(map[string]*dedupNode),
	}
	if err := s.loadPersistedMetadata(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) loadPersistedMetadata() error {
	if rawApplied, ok, err := s.eng.GetSystem(sysAppliedKey); err != nil {
		return err
	} else if ok && len(rawApplied) == 16 {
		s.appliedIndex = binary.LittleEndian.Uint64(rawApplied[0:8])
		s.appliedTerm = binary.LittleEndian.Uint64(rawApplied[8:16])
	}

	if rawMem, ok, err := s.eng.GetSystem(sysMembershipKey); err != nil {
		return err
	} else if ok {
		members, merr := decodeMembershipBytes(rawMem)
		if merr != nil {
			return merr
		}
		s.membership = members
	}

	dedupItems, err := s.eng.ScanSystem(sysDedupPrefix)
	if err != nil {
		return err
	}
	for _, item := range dedupItems {
		cid := item.Key[len(sysDedupPrefix):]
		entry, derr := decodeDedupEntry(item.Value)
		if derr != nil {
			return derr
		}
		node := &dedupNode{
			clientID: cid,
			heapIdx:  len(s.expireHeap),
			entry:    entry,
		}
		s.dedup[cid] = node
		s.expireHeap = append(s.expireHeap, node)
	}
	heap.Init(&s.expireHeap)
	return nil
}

// Engine returns the underlying storage.Engine.
func (s *Store) Engine() storage.Engine {
	return s.eng
}

// PersistedApplied returns the highest Raft (index, term) persisted inside the engine.
func (s *Store) PersistedApplied() (uint64, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.appliedIndex, s.appliedTerm
}

// Close closes the underlying storage engine.
func (s *Store) Close() error {
	if s.eng == nil {
		return nil
	}
	return s.eng.Close()
}

// Get returns a copy of the value for key and whether it exists.
func (s *Store) Get(key string) ([]byte, bool) {
	v, ok, err := s.eng.Get(key)
	if err != nil {
		return nil, false
	}
	return v, ok
}

// GetStrict retrieves key and returns any underlying storage error.
func (s *Store) GetStrict(key string) ([]byte, bool, error) {
	return s.eng.Get(key)
}

// Scan returns ordered KV pairs in [start, end) up to limit.
func (s *Store) Scan(start, end string, limit int) ([]storage.KVPair, error) {
	return s.eng.Scan(start, end, limit)
}

// ScanOpts executes an ordered range, prefix, reverse, or paginated scan.
func (s *Store) ScanOpts(opts storage.ScanOptions) (storage.ScanResult, error) {
	return s.eng.ScanOpts(opts)
}

// Len returns the key count tracked by the storage engine.
func (s *Store) Len() int {
	return int(s.eng.Stats().KeysApprox) //nolint:gosec // cluster key count
}

// Stats returns a point-in-time telemetry snapshot from the underlying storage engine.
func (s *Store) Stats() storage.EngineStats {
	return s.eng.Stats()
}

// DedupLen returns the number of active client sessions in the dedup table.
func (s *Store) DedupLen() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.dedup)
}

// Membership returns a copy of the tracked cluster membership.
func (s *Store) Membership() []snapshot.Member {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]snapshot.Member, len(s.membership))
	copy(out, s.membership)
	return out
}

// SetMembership updates the cluster membership tracked inside snapshot bodies and engine metadata.
func (s *Store) SetMembership(members []snapshot.Member) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.membership = make([]snapshot.Member, len(members))
	copy(s.membership, members)
	if err := s.eng.ApplyBatch([]storage.WriteOp{{
		System: true,
		Key:    sysMembershipKey,
		Value:  encodeMembershipBytes(s.membership),
	}}); err != nil {
		return
	}
}

// RecordApplied atomically persists Raft applied watermark and optional membership
// for NoOp and ConfigChange entries.
func (s *Store) RecordApplied(index, term uint64, members []snapshot.Member) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ops []storage.WriteOp
	if index > 0 {
		ops = append(ops, storage.WriteOp{
			System: true,
			Key:    sysAppliedKey,
			Value:  encodeAppliedMeta(index, term),
		})
	}
	if members != nil {
		ops = append(ops, storage.WriteOp{
			System: true,
			Key:    sysMembershipKey,
			Value:  encodeMembershipBytes(members),
		})
	}
	if len(ops) > 0 {
		if err := s.eng.ApplyBatch(ops); err != nil {
			return err
		}
	}
	if members != nil {
		s.membership = make([]snapshot.Member, len(members))
		copy(s.membership, members)
	}
	if index > s.appliedIndex {
		s.appliedIndex = index
		s.appliedTerm = term
	}
	return nil
}

// Apply executes cmd against the store without associating a specific Raft log index.
func (s *Store) Apply(cmd Command) ApplyResult {
	res, err := s.ApplyAt(0, 0, cmd)
	if err != nil {
		return ApplyResult{ErrCode: ErrCodeInvalidArg}
	}
	return res
}

// ApplyAt deterministically executes cmd at (index, term), persists KV changes,
// dedup state, session expirations, and applied watermark atomically in one
// storage ApplyBatch, and returns any underlying storage error.
func (s *Store) ApplyAt(index, term uint64, cmd Command) (ApplyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var expiredIDs []string
	if cmd.TimestampUnixNano > 0 {
		expiredIDs = s.collectExpiredLocked(cmd.TimestampUnixNano)
	}

	var ops []storage.WriteOp
	for _, cid := range expiredIDs {
		ops = append(ops, storage.WriteOp{
			System: true,
			Key:    sysDedupPrefix + cid,
			Delete: true,
		})
	}
	if index > 0 {
		ops = append(ops, storage.WriteOp{
			System: true,
			Key:    sysAppliedKey,
			Value:  encodeAppliedMeta(index, term),
		})
	}

	commitMeta := func(updatedNode *dedupNode, newEntry *DedupEntry) error {
		if len(ops) > 0 {
			if err := s.eng.ApplyBatch(ops); err != nil {
				return err
			}
		}
		for _, cid := range expiredIDs {
			s.evictSessionByIDLocked(cid)
		}
		if newEntry != nil {
			if updatedNode != nil {
				updatedNode.entry = *newEntry
				heap.Fix(&s.expireHeap, updatedNode.heapIdx)
			} else {
				node := &dedupNode{
					clientID: cmd.ClientID,
					entry:    *newEntry,
				}
				s.dedup[cmd.ClientID] = node
				heap.Push(&s.expireHeap, node)
			}
		}
		if index > s.appliedIndex {
			s.appliedIndex = index
			s.appliedTerm = term
		}
		return nil
	}

	if cmd.Type == CmdNoOp || cmd.Type == CmdConfigChange {
		if err := commitMeta(nil, nil); err != nil {
			return ApplyResult{}, err
		}
		return ApplyResult{ErrCode: ErrCodeOK}, nil
	}

	if cmd.Type != CmdTxn && cmd.Key == "" {
		if err := commitMeta(nil, nil); err != nil {
			return ApplyResult{}, err
		}
		return ApplyResult{ErrCode: ErrCodeInvalidArg}, nil
	}
	if cmd.Type == CmdTxn && !validTxnCommand(cmd) {
		if err := commitMeta(nil, nil); err != nil {
			return ApplyResult{}, err
		}
		return ApplyResult{ErrCode: ErrCodeInvalidArg}, nil
	}

	hasSession := cmd.ClientID != "" && cmd.Seq > 0
	if hasSession {
		if node, ok := s.dedup[cmd.ClientID]; ok {
			if cmd.Seq == node.entry.LastSeq {
				updatedEntry := node.entry
				var updatedPtr *DedupEntry
				if cmd.TimestampUnixNano > node.entry.LastActiveUnixNano {
					updatedEntry.LastActiveUnixNano = cmd.TimestampUnixNano
					updatedPtr = &updatedEntry
					ops = append(ops, storage.WriteOp{
						System: true,
						Key:    sysDedupPrefix + cmd.ClientID,
						Value:  encodeDedupEntry(updatedEntry),
					})
				}
				if err := commitMeta(node, updatedPtr); err != nil {
					return ApplyResult{}, err
				}
				res := cloneResult(node.entry.LastResult)
				res.Deduplicated = true
				return res, nil
			}
			if cmd.Seq < node.entry.LastSeq {
				if err := commitMeta(nil, nil); err != nil {
					return ApplyResult{}, err
				}
				return ApplyResult{ErrCode: ErrCodeStaleSeq}, nil
			}
		}
	}

	var res ApplyResult
	switch cmd.Type {
	case CmdPut:
		ops = append(ops, storage.WriteOp{Key: cmd.Key, Value: cloneBytes(cmd.Value)})
		res = ApplyResult{ErrCode: ErrCodeOK}
	case CmdDelete:
		_, existed, gerr := s.eng.Get(cmd.Key)
		if gerr != nil {
			return ApplyResult{}, gerr
		}
		ops = append(ops, storage.WriteOp{Key: cmd.Key, Delete: true})
		res = ApplyResult{ErrCode: ErrCodeOK, Deleted: existed}
	case CmdCAS:
		cur, exists, gerr := s.eng.Get(cmd.Key)
		if gerr != nil {
			return ApplyResult{}, gerr
		}
		matched := false
		if cmd.ExpectedPresent {
			matched = exists && bytes.Equal(cur, cmd.ExpectedValue)
		} else {
			matched = !exists
		}
		if matched {
			ops = append(ops, storage.WriteOp{Key: cmd.Key, Value: cloneBytes(cmd.Value)})
			res = ApplyResult{
				ErrCode:    ErrCodeOK,
				CASMatched: true,
			}
		} else {
			res = ApplyResult{
				ErrCode:      ErrCodeOK,
				CASMatched:   false,
				KeyExists:    exists,
				CurrentValue: cloneBytes(cur),
			}
		}
	case CmdTxn:
		failedKey, condOK, gerr := s.evaluateTxnConditionsLocked(cmd.TxnConditions)
		if gerr != nil {
			return ApplyResult{}, gerr
		}
		if !condOK {
			res = ApplyResult{
				ErrCode:      ErrCodeOK,
				TxnSucceeded: false,
				TxnFailedKey: failedKey,
			}
		} else {
			for _, op := range cmd.TxnOps {
				switch op.Type {
				case TxnOpPut:
					ops = append(ops, storage.WriteOp{Key: op.Key, Value: cloneBytes(op.Value)})
				case TxnOpDelete:
					ops = append(ops, storage.WriteOp{Key: op.Key, Delete: true})
				}
			}
			res = ApplyResult{
				ErrCode:       ErrCodeOK,
				TxnSucceeded:  true,
				TxnAppliedOps: uint32(len(cmd.TxnOps)), //nolint:gosec // bounded by server txn limit
			}
		}
	default:
		return ApplyResult{ErrCode: ErrCodeInvalidArg}, nil
	}

	var existingNode *dedupNode
	var newEntryPtr *DedupEntry
	if hasSession {
		newEntry := DedupEntry{
			LastSeq:            cmd.Seq,
			LastResult:         cloneResult(res),
			LastActiveUnixNano: cmd.TimestampUnixNano,
		}
		existingNode = s.dedup[cmd.ClientID]
		newEntryPtr = &newEntry
		ops = append(ops, storage.WriteOp{
			System: true,
			Key:    sysDedupPrefix + cmd.ClientID,
			Value:  encodeDedupEntry(newEntry),
		})
	}
	if err := commitMeta(existingNode, newEntryPtr); err != nil {
		return ApplyResult{}, err
	}
	return res, nil
}

func (s *Store) collectExpiredLocked(nowUnixNano int64) []string {
	ttlNano := int64(SessionTTL)
	var expired []string
	// Pop all expired sessions temporarily so we collect the exact victim set, then push them
	// back so s.dedup/s.expireHeap only drop them after ApplyBatch persists.
	for len(s.expireHeap) > 0 {
		if nowUnixNano-s.expireHeap[0].entry.LastActiveUnixNano <= ttlNano {
			break
		}
		popped, ok := heap.Pop(&s.expireHeap).(*dedupNode)
		if !ok {
			break
		}
		expired = append(expired, popped.clientID)
	}
	for _, cid := range expired {
		if node, ok := s.dedup[cid]; ok {
			heap.Push(&s.expireHeap, node)
		}
	}
	return expired
}

func (s *Store) evictSessionByIDLocked(cid string) {
	node, ok := s.dedup[cid]
	if !ok {
		return
	}
	if node.heapIdx >= 0 && node.heapIdx < len(s.expireHeap) {
		heap.Remove(&s.expireHeap, node.heapIdx)
	}
	delete(s.dedup, cid)
}

// ImmutableSnapshot captures a consistent point-in-time view of KV entries,
// client dedup sessions, and cluster membership without serializing on the apply path.
// Callers must invoke Encode and/or Release when done.
type ImmutableSnapshot struct {
	engSnap   storage.StorageSnapshot
	clients   []string
	dedupCopy map[string]DedupEntry
	members   []snapshot.Member
	estHeader int
	mu        sync.Mutex
	released  bool
}

// CaptureImmutableSnapshot grabs an immutable StorageSnapshot and metadata copies
// under Store's lock in O(1) without scanning or sorting the dataset.
func (s *Store) CaptureImmutableSnapshot() (*ImmutableSnapshot, error) {
	s.mu.RLock()
	engSnap, err := s.eng.Snapshot()
	if err != nil {
		s.mu.RUnlock()
		return nil, err
	}

	estHeader := 4 + 2 + 4 + 4 + 4
	clients := make([]string, 0, len(s.dedup))
	dedupCopy := make(map[string]DedupEntry, len(s.dedup))
	for cid, node := range s.dedup {
		clients = append(clients, cid)
		dedupCopy[cid] = DedupEntry{
			LastSeq:            node.entry.LastSeq,
			LastActiveUnixNano: node.entry.LastActiveUnixNano,
			LastResult:         cloneResult(node.entry.LastResult),
		}
		estHeader += 4 + len(cid) + 8 + 8 + 4 + 4 + len(node.entry.LastResult.CurrentValue) + 1 + 4 + 4 + len(node.entry.LastResult.TxnFailedKey)
	}
	members := make([]snapshot.Member, len(s.membership))
	copy(members, s.membership)
	for _, m := range members {
		estHeader += 4 + len(m.ID) + 4 + len(m.RaftAddr) + 1
	}
	s.mu.RUnlock()

	return &ImmutableSnapshot{
		engSnap:   engSnap,
		clients:   clients,
		dedupCopy: dedupCopy,
		members:   members,
		estHeader: estHeader,
	}, nil
}

// Encode streams the immutable snapshot into KVSM binary bytes without holding Store locks.
func (is *ImmutableSnapshot) Encode() ([]byte, error) {
	is.mu.Lock()
	if is.released || is.engSnap == nil {
		is.mu.Unlock()
		return nil, storage.ErrClosed
	}
	engSnap := is.engSnap
	is.mu.Unlock()

	items, err := engSnap.Scan("", "", 0)
	if err != nil {
		return nil, err
	}
	estSize := is.estHeader
	for _, item := range items {
		estSize += 4 + len(item.Key) + 4 + len(item.Value)
	}

	var buf bytes.Buffer
	buf.Grow(estSize)
	buf.WriteString(snapshotBodyMagic)
	writeU16(&buf, snapshotBodyVer)

	// 1. Deterministic KV map (already sorted lexicographically by StorageSnapshot).
	writeU32(&buf, uint32(len(items))) //nolint:gosec // map count fits uint32
	for _, item := range items {
		writeBytes(&buf, []byte(item.Key))
		writeBytes(&buf, item.Value)
	}

	// 2. Deterministic Dedup table.
	clients := append([]string(nil), is.clients...)
	sort.Strings(clients)
	writeU32(&buf, uint32(len(clients))) //nolint:gosec // session count fits uint32
	for _, cid := range clients {
		entry := is.dedupCopy[cid]
		writeBytes(&buf, []byte(cid))
		writeU64(&buf, entry.LastSeq)
		writeU64(&buf, uint64(entry.LastActiveUnixNano)) //nolint:gosec // preserving signed int64 bits
		buf.WriteByte(byte(entry.LastResult.ErrCode))
		buf.WriteByte(boolByte(entry.LastResult.Deleted))
		buf.WriteByte(boolByte(entry.LastResult.CASMatched))
		buf.WriteByte(boolByte(entry.LastResult.KeyExists))
		writeBytes(&buf, entry.LastResult.CurrentValue)
		buf.WriteByte(boolByte(entry.LastResult.TxnSucceeded))
		writeU32(&buf, entry.LastResult.TxnAppliedOps)
		writeBytes(&buf, []byte(entry.LastResult.TxnFailedKey))
	}

	// 3. Deterministic cluster membership.
	members := append([]snapshot.Member(nil), is.members...)
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	writeU32(&buf, uint32(len(members))) //nolint:gosec // member count fits uint32
	for _, m := range members {
		writeBytes(&buf, []byte(m.ID))
		writeBytes(&buf, []byte(m.RaftAddr))
		buf.WriteByte(byte(m.Role))
	}

	return buf.Bytes(), nil
}

// Release unpins the underlying StorageSnapshot handle.
func (is *ImmutableSnapshot) Release() error {
	is.mu.Lock()
	if is.released {
		is.mu.Unlock()
		return nil
	}
	is.released = true
	engSnap := is.engSnap
	is.engSnap = nil
	is.mu.Unlock()
	if engSnap == nil {
		return nil
	}
	return engSnap.Release()
}

// Snapshot serializes the full KV dataset, client dedup table, and membership
// deterministically from a pinned point-in-time StorageSnapshot.
func (s *Store) Snapshot() (snapBytes []byte, retErr error) {
	imm, err := s.CaptureImmutableSnapshot()
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, imm.Release())
	}()
	return imm.Encode()
}

// Restore atomically replaces the storage engine state, dedup table, and membership
// from serialized snapshot bytes.
func (s *Store) Restore(raw []byte) error {
	return s.RestoreAt(0, 0, raw)
}

// RestoreAt atomically restores raw snapshot bytes and records (index, term)
// as the engine's persisted applied watermark.
func (s *Store) RestoreAt(index, term uint64, raw []byte) error {
	r := &byteReader{b: raw}
	magic, err := r.readN(4)
	if err != nil || string(magic) != snapshotBodyMagic {
		return fmt.Errorf("%w: bad magic", ErrCorruptState)
	}
	ver, err := r.readU16()
	if err != nil || (ver != 1 && ver != snapshotBodyVer) {
		return fmt.Errorf("%w: unsupported version %d", ErrCorruptState, ver)
	}

	kvCount, err := r.readU32()
	if err != nil {
		return fmt.Errorf("%w: read kv count: %w", ErrCorruptState, err)
	}
	userEntries := make([]storage.KVPair, 0, kvCount)
	for range kvCount {
		kb, kerr := r.readLenBytes()
		if kerr != nil {
			return fmt.Errorf("%w: read key: %w", ErrCorruptState, kerr)
		}
		vb, verr := r.readLenBytes()
		if verr != nil {
			return fmt.Errorf("%w: read value: %w", ErrCorruptState, verr)
		}
		userEntries = append(userEntries, storage.KVPair{Key: string(kb), Value: vb})
	}

	dedupCount, err := r.readU32()
	if err != nil {
		return fmt.Errorf("%w: read dedup count: %w", ErrCorruptState, err)
	}
	newDedup := make(map[string]*dedupNode, dedupCount)
	newHeap := make(dedupMinHeap, 0, dedupCount)
	sysEntries := make([]storage.KVPair, 0, int(dedupCount)+2)
	for range dedupCount {
		cb, cerr := r.readLenBytes()
		if cerr != nil {
			return fmt.Errorf("%w: read client id: %w", ErrCorruptState, cerr)
		}
		seq, serr := r.readU64()
		if serr != nil {
			return fmt.Errorf("%w: read seq: %w", ErrCorruptState, serr)
		}
		ts, terr := r.readU64()
		if terr != nil {
			return fmt.Errorf("%w: read timestamp: %w", ErrCorruptState, terr)
		}
		flags, ferr := r.readN(4)
		if ferr != nil {
			return fmt.Errorf("%w: read result flags: %w", ErrCorruptState, ferr)
		}
		curVal, verr := r.readLenBytes()
		if verr != nil {
			return fmt.Errorf("%w: read current value: %w", ErrCorruptState, verr)
		}
		var (
			txnSucc   bool
			txnOps    uint32
			failedKey string
		)
		if ver >= 2 {
			tb, terr := r.readN(1)
			if terr != nil {
				return fmt.Errorf("%w: read txn succeeded: %w", ErrCorruptState, terr)
			}
			txnSucc = tb[0] == 1
			txnOps, terr = r.readU32()
			if terr != nil {
				return fmt.Errorf("%w: read txn applied ops: %w", ErrCorruptState, terr)
			}
			fk, fErr := r.readLenBytes()
			if fErr != nil {
				return fmt.Errorf("%w: read txn failed key: %w", ErrCorruptState, fErr)
			}
			failedKey = string(fk)
		}
		cid := string(cb)
		entry := DedupEntry{
			LastSeq:            seq,
			LastActiveUnixNano: int64(ts), //nolint:gosec // restoring signed int64 bits
			LastResult: ApplyResult{
				ErrCode:       ErrCode(flags[0]),
				Deleted:       flags[1] == 1,
				CASMatched:    flags[2] == 1,
				KeyExists:     flags[3] == 1,
				CurrentValue:  curVal,
				TxnSucceeded:  txnSucc,
				TxnAppliedOps: txnOps,
				TxnFailedKey:  failedKey,
			},
		}
		node := &dedupNode{
			clientID: cid,
			heapIdx:  len(newHeap),
			entry:    entry,
		}
		newDedup[cid] = node
		newHeap = append(newHeap, node)
		sysEntries = append(sysEntries, storage.KVPair{
			Key:   sysDedupPrefix + cid,
			Value: encodeDedupEntry(entry),
		})
	}
	heap.Init(&newHeap)

	memCount, err := r.readU32()
	if err != nil {
		return fmt.Errorf("%w: read membership count: %w", ErrCorruptState, err)
	}
	newMembers := make([]snapshot.Member, 0, memCount)
	for range memCount {
		idb, ierr := r.readLenBytes()
		if ierr != nil {
			return fmt.Errorf("%w: read member id: %w", ErrCorruptState, ierr)
		}
		ab, aerr := r.readLenBytes()
		if aerr != nil {
			return fmt.Errorf("%w: read member addr: %w", ErrCorruptState, aerr)
		}
		rb, rerr := r.readN(1)
		if rerr != nil {
			return fmt.Errorf("%w: read member role: %w", ErrCorruptState, rerr)
		}
		newMembers = append(newMembers, snapshot.Member{
			ID:       string(idb),
			RaftAddr: string(ab),
			Role:     snapshot.MemberRole(rb[0]),
		})
	}

	if r.remaining() != 0 {
		return fmt.Errorf("%w: %d trailing bytes", ErrCorruptState, r.remaining())
	}

	sysEntries = append(sysEntries, storage.KVPair{
		Key:   sysMembershipKey,
		Value: encodeMembershipBytes(newMembers),
	})
	if index > 0 {
		sysEntries = append(sysEntries, storage.KVPair{
			Key:   sysAppliedKey,
			Value: encodeAppliedMeta(index, term),
		})
	}

	if err := s.eng.ReplaceAll(userEntries, sysEntries); err != nil {
		return err
	}

	s.mu.Lock()
	s.dedup = newDedup
	s.expireHeap = newHeap
	s.membership = newMembers
	if index > 0 {
		s.appliedIndex = index
		s.appliedTerm = term
	}
	s.mu.Unlock()
	return nil
}

// EncodeCommand serializes a Command as a protobuf raftkv.v1.Command (§5.5).
func EncodeCommand(cmd Command) ([]byte, error) {
	if cmd.Type < CmdPut || cmd.Type > CmdTxn {
		return nil, fmt.Errorf("%w: unknown command type %d", ErrInvalidCommand, cmd.Type)
	}
	pbConds := make([]*raftkvv1.TxnCondition, len(cmd.TxnConditions))
	for i, c := range cmd.TxnConditions {
		pbConds[i] = &raftkvv1.TxnCondition{
			Key:            c.Key,
			Target:         raftkvv1.TxnCompareTarget(c.Target),
			ExpectedExists: c.ExpectedExists,
			ExpectedValue:  c.ExpectedValue,
		}
	}
	pbOps := make([]*raftkvv1.TxnOp, len(cmd.TxnOps))
	for i, op := range cmd.TxnOps {
		pbOps[i] = &raftkvv1.TxnOp{
			Type:  raftkvv1.TxnOpType(op.Type),
			Key:   op.Key,
			Value: op.Value,
		}
	}
	pb := &raftkvv1.Command{
		Type:              raftkvv1.CommandType(cmd.Type),
		ClientId:          cmd.ClientID,
		Seq:               cmd.Seq,
		TimestampUnixNano: cmd.TimestampUnixNano,
		Key:               cmd.Key,
		Value:             cmd.Value,
		ExpectedValue:     cmd.ExpectedValue,
		ExpectedPresent:   cmd.ExpectedPresent,
		ConfigData:        cmd.ConfigData,
		TxnConditions:     pbConds,
		TxnOps:            pbOps,
	}
	return proto.Marshal(pb)
}

// DecodeCommand deserializes a Command from protobuf raftkv.v1.Command bytes (§5.5).
func DecodeCommand(raw []byte) (Command, error) {
	if len(raw) == 0 {
		return Command{}, fmt.Errorf("%w: empty payload", ErrInvalidCommand)
	}
	var pb raftkvv1.Command
	if err := proto.Unmarshal(raw, &pb); err != nil {
		return Command{}, fmt.Errorf("%w: protobuf unmarshal: %w", ErrInvalidCommand, err)
	}
	rawType := pb.GetType()
	if rawType < raftkvv1.CommandType_COMMAND_TYPE_PUT || rawType > raftkvv1.CommandType_COMMAND_TYPE_TXN {
		return Command{}, fmt.Errorf("%w: unknown command type %d", ErrInvalidCommand, rawType)
	}
	cmdType := CommandType(rawType) //nolint:gosec // range checked [1..6] above

	var conds []TxnCondition
	if len(pb.GetTxnConditions()) > 0 {
		conds = make([]TxnCondition, len(pb.GetTxnConditions()))
		for i, c := range pb.GetTxnConditions() {
			t := c.GetTarget()
			if t != raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_EXISTS && t != raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_VALUE {
				return Command{}, fmt.Errorf("%w: invalid txn compare target %d", ErrInvalidCommand, t)
			}
			conds[i] = TxnCondition{
				Key:            c.GetKey(),
				Target:         TxnCompareTarget(t), //nolint:gosec // checked above
				ExpectedExists: c.GetExpectedExists(),
				ExpectedValue:  cloneBytes(c.GetExpectedValue()),
			}
		}
	}
	var ops []TxnOp
	if len(pb.GetTxnOps()) > 0 {
		ops = make([]TxnOp, len(pb.GetTxnOps()))
		for i, op := range pb.GetTxnOps() {
			ot := op.GetType()
			if ot != raftkvv1.TxnOpType_TXN_OP_TYPE_PUT && ot != raftkvv1.TxnOpType_TXN_OP_TYPE_DELETE {
				return Command{}, fmt.Errorf("%w: invalid txn op type %d", ErrInvalidCommand, ot)
			}
			ops[i] = TxnOp{
				Type:  TxnOpType(ot), //nolint:gosec // checked above
				Key:   op.GetKey(),
				Value: cloneBytes(op.GetValue()),
			}
		}
	}

	return Command{
		Type:              cmdType,
		ClientID:          pb.GetClientId(),
		Seq:               pb.GetSeq(),
		TimestampUnixNano: pb.GetTimestampUnixNano(),
		Key:               pb.GetKey(),
		Value:             cloneBytes(pb.GetValue()),
		ExpectedValue:     cloneBytes(pb.GetExpectedValue()),
		ExpectedPresent:   pb.GetExpectedPresent(),
		ConfigData:        cloneBytes(pb.GetConfigData()),
		TxnConditions:     conds,
		TxnOps:            ops,
	}, nil
}

// DecodeCommandForFuzz exposes command protobuf decoding for fuzz testing.
func DecodeCommandForFuzz(raw []byte) error {
	_, err := DecodeCommand(raw)
	return err
}

func validTxnCommand(cmd Command) bool {
	if len(cmd.TxnConditions) == 0 && len(cmd.TxnOps) == 0 {
		return false
	}
	for _, c := range cmd.TxnConditions {
		if c.Key == "" || (c.Target != TxnCompareExists && c.Target != TxnCompareValue) {
			return false
		}
	}
	for _, op := range cmd.TxnOps {
		if op.Key == "" || (op.Type != TxnOpPut && op.Type != TxnOpDelete) {
			return false
		}
	}
	return true
}

func (s *Store) evaluateTxnConditionsLocked(conds []TxnCondition) (string, bool, error) {
	for _, c := range conds {
		cur, exists, err := s.eng.Get(c.Key)
		if err != nil {
			return "", false, err
		}
		switch c.Target {
		case TxnCompareExists:
			if exists != c.ExpectedExists {
				return c.Key, false, nil
			}
		case TxnCompareValue:
			if !exists || !bytes.Equal(cur, c.ExpectedValue) {
				return c.Key, false, nil
			}
		default:
			return c.Key, false, nil
		}
	}
	return "", true, nil
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func cloneResult(r ApplyResult) ApplyResult {
	r.CurrentValue = cloneBytes(r.CurrentValue)
	return r
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

func writeU16(buf *bytes.Buffer, v uint16) {
	var b [2]byte
	binary.LittleEndian.PutUint16(b[:], v)
	buf.Write(b[:])
}

func writeU32(buf *bytes.Buffer, v uint32) {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], v)
	buf.Write(b[:])
}

func writeU64(buf *bytes.Buffer, v uint64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	buf.Write(b[:])
}

func writeBytes(buf *bytes.Buffer, p []byte) {
	if p == nil {
		writeU32(buf, 0xFFFFFFFF)
		return
	}
	writeU32(buf, uint32(len(p))) //nolint:gosec // caller payload sizes fit uint32
	buf.Write(p)
}

type byteReader struct {
	b   []byte
	pos int
}

func (r *byteReader) remaining() int {
	return len(r.b) - r.pos
}

func (r *byteReader) readN(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.b) {
		return nil, errors.New("unexpected EOF")
	}
	out := r.b[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

func (r *byteReader) readU16() (uint16, error) {
	b, err := r.readN(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

func (r *byteReader) readU32() (uint32, error) {
	b, err := r.readN(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *byteReader) readU64() (uint64, error) {
	b, err := r.readN(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (r *byteReader) readLenBytes() ([]byte, error) {
	n, err := r.readU32()
	if err != nil {
		return nil, err
	}
	if n == 0xFFFFFFFF {
		return nil, nil
	}
	if int(n) > r.remaining() {
		return nil, errors.New("truncated byte slice")
	}
	raw, err := r.readN(int(n))
	if err != nil {
		return nil, err
	}
	return cloneBytes(raw), nil
}

func encodeAppliedMeta(index, term uint64) []byte {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[0:8], index)
	binary.LittleEndian.PutUint64(b[8:16], term)
	return b[:]
}

func encodeDedupEntry(entry DedupEntry) []byte {
	var buf bytes.Buffer
	writeU64(&buf, entry.LastSeq)
	writeU64(&buf, uint64(entry.LastActiveUnixNano)) //nolint:gosec // preserving signed int64 bits
	buf.WriteByte(byte(entry.LastResult.ErrCode))
	buf.WriteByte(boolByte(entry.LastResult.Deleted))
	buf.WriteByte(boolByte(entry.LastResult.CASMatched))
	buf.WriteByte(boolByte(entry.LastResult.KeyExists))
	writeBytes(&buf, entry.LastResult.CurrentValue)
	buf.WriteByte(boolByte(entry.LastResult.TxnSucceeded))
	writeU32(&buf, entry.LastResult.TxnAppliedOps)
	writeBytes(&buf, []byte(entry.LastResult.TxnFailedKey))
	return buf.Bytes()
}

func decodeDedupEntry(raw []byte) (DedupEntry, error) {
	r := &byteReader{b: raw}
	seq, err := r.readU64()
	if err != nil {
		return DedupEntry{}, fmt.Errorf("%w: decode dedup seq: %w", ErrCorruptState, err)
	}
	ts, err := r.readU64()
	if err != nil {
		return DedupEntry{}, fmt.Errorf("%w: decode dedup ts: %w", ErrCorruptState, err)
	}
	flags, err := r.readN(4)
	if err != nil {
		return DedupEntry{}, fmt.Errorf("%w: decode dedup flags: %w", ErrCorruptState, err)
	}
	curVal, err := r.readLenBytes()
	if err != nil {
		return DedupEntry{}, fmt.Errorf("%w: decode dedup val: %w", ErrCorruptState, err)
	}
	var (
		txnSucc   bool
		txnOps    uint32
		failedKey string
	)
	if r.remaining() > 0 {
		tb, terr := r.readN(1)
		if terr != nil {
			return DedupEntry{}, fmt.Errorf("%w: decode dedup txn ok: %w", ErrCorruptState, terr)
		}
		txnSucc = tb[0] == 1
		txnOps, terr = r.readU32()
		if terr != nil {
			return DedupEntry{}, fmt.Errorf("%w: decode dedup txn ops: %w", ErrCorruptState, terr)
		}
		fk, fErr := r.readLenBytes()
		if fErr != nil {
			return DedupEntry{}, fmt.Errorf("%w: decode dedup txn key: %w", ErrCorruptState, fErr)
		}
		failedKey = string(fk)
	}
	if r.remaining() != 0 {
		return DedupEntry{}, fmt.Errorf("%w: decode dedup trailing bytes", ErrCorruptState)
	}
	return DedupEntry{
		LastSeq:            seq,
		LastActiveUnixNano: int64(ts), //nolint:gosec // restoring signed int64 bits
		LastResult: ApplyResult{
			ErrCode:       ErrCode(flags[0]),
			Deleted:       flags[1] == 1,
			CASMatched:    flags[2] == 1,
			KeyExists:     flags[3] == 1,
			CurrentValue:  curVal,
			TxnSucceeded:  txnSucc,
			TxnAppliedOps: txnOps,
			TxnFailedKey:  failedKey,
		},
	}, nil
}

func encodeMembershipBytes(members []snapshot.Member) []byte {
	sorted := make([]snapshot.Member, len(members))
	copy(sorted, members)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	var buf bytes.Buffer
	writeU32(&buf, uint32(len(sorted))) //nolint:gosec // member count fits uint32
	for _, m := range sorted {
		writeBytes(&buf, []byte(m.ID))
		writeBytes(&buf, []byte(m.RaftAddr))
		buf.WriteByte(byte(m.Role))
	}
	return buf.Bytes()
}

func decodeMembershipBytes(raw []byte) ([]snapshot.Member, error) {
	r := &byteReader{b: raw}
	count, err := r.readU32()
	if err != nil {
		return nil, fmt.Errorf("%w: decode membership count: %w", ErrCorruptState, err)
	}
	out := make([]snapshot.Member, 0, count)
	for range count {
		idb, ierr := r.readLenBytes()
		if ierr != nil {
			return nil, fmt.Errorf("%w: decode member id: %w", ErrCorruptState, ierr)
		}
		ab, aerr := r.readLenBytes()
		if aerr != nil {
			return nil, fmt.Errorf("%w: decode member addr: %w", ErrCorruptState, aerr)
		}
		rb, rerr := r.readN(1)
		if rerr != nil {
			return nil, fmt.Errorf("%w: decode member role: %w", ErrCorruptState, rerr)
		}
		out = append(out, snapshot.Member{
			ID:       string(idb),
			RaftAddr: string(ab),
			Role:     snapshot.MemberRole(rb[0]),
		})
	}
	if r.remaining() != 0 {
		return nil, fmt.Errorf("%w: decode membership trailing bytes", ErrCorruptState)
	}
	return out, nil
}
