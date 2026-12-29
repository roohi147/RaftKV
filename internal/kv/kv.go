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
)

const (
	// SessionTTL is the idle duration after which client dedup entries expire
	// deterministically based on replicated leader timestamps (§5.5).
	SessionTTL = time.Hour

	snapshotBodyMagic = "KVSM"
	snapshotBodyVer   = uint16(1)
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
)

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
}

// ApplyResult is the deterministic output of applying a Command.
type ApplyResult struct {
	ErrCode      ErrCode
	Deleted      bool
	CASMatched   bool
	KeyExists    bool
	CurrentValue []byte
	Deduplicated bool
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

// Store is the deterministic in-memory KV state machine with client-session
// deduplication and snapshot serialization.
type Store struct {
	mu         sync.RWMutex
	data       map[string][]byte
	dedup      map[string]*dedupNode
	expireHeap dedupMinHeap
	membership []snapshot.Member
}

// NewStore creates an empty KV Store.
func NewStore() *Store {
	return &Store{
		data:  make(map[string][]byte),
		dedup: make(map[string]*dedupNode),
	}
}

// Get returns a copy of the value for key and whether it exists.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	if !ok {
		return nil, false
	}
	return cloneBytes(v), true
}

// Len returns the number of keys currently stored.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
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

// SetMembership updates the cluster membership tracked inside snapshot bodies.
func (s *Store) SetMembership(members []snapshot.Member) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.membership = make([]snapshot.Member, len(members))
	copy(s.membership, members)
}

// Apply deterministically executes cmd against the state machine, enforces
// client-session deduplication, and expires sessions idle > SessionTTL using
// cmd.TimestampUnixNano (never wall-clock time).
func (s *Store) Apply(cmd Command) ApplyResult {
	s.mu.Lock()
	defer s.mu.Unlock()

	if cmd.TimestampUnixNano > 0 {
		s.expireSessionsLocked(cmd.TimestampUnixNano)
	}

	if cmd.Type == CmdNoOp || cmd.Type == CmdConfigChange {
		return ApplyResult{ErrCode: ErrCodeOK}
	}

	if cmd.Key == "" {
		return ApplyResult{ErrCode: ErrCodeInvalidArg}
	}

	hasSession := cmd.ClientID != "" && cmd.Seq > 0
	if hasSession {
		if node, ok := s.dedup[cmd.ClientID]; ok {
			if cmd.Seq == node.entry.LastSeq {
				if cmd.TimestampUnixNano > node.entry.LastActiveUnixNano {
					node.entry.LastActiveUnixNano = cmd.TimestampUnixNano
					heap.Fix(&s.expireHeap, node.heapIdx)
				}
				res := cloneResult(node.entry.LastResult)
				res.Deduplicated = true
				return res
			}
			if cmd.Seq < node.entry.LastSeq {
				return ApplyResult{ErrCode: ErrCodeStaleSeq}
			}
		}
	}

	var res ApplyResult
	switch cmd.Type {
	case CmdPut:
		s.data[cmd.Key] = cloneBytes(cmd.Value)
		res = ApplyResult{ErrCode: ErrCodeOK}
	case CmdDelete:
		_, existed := s.data[cmd.Key]
		delete(s.data, cmd.Key)
		res = ApplyResult{ErrCode: ErrCodeOK, Deleted: existed}
	case CmdCAS:
		cur, exists := s.data[cmd.Key]
		matched := false
		if cmd.ExpectedPresent {
			matched = exists && bytes.Equal(cur, cmd.ExpectedValue)
		} else {
			matched = !exists
		}
		if matched {
			s.data[cmd.Key] = cloneBytes(cmd.Value)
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
	default:
		return ApplyResult{ErrCode: ErrCodeInvalidArg}
	}

	if hasSession {
		newEntry := DedupEntry{
			LastSeq:            cmd.Seq,
			LastResult:         cloneResult(res),
			LastActiveUnixNano: cmd.TimestampUnixNano,
		}
		if node, exists := s.dedup[cmd.ClientID]; exists {
			node.entry = newEntry
			heap.Fix(&s.expireHeap, node.heapIdx)
		} else {
			node := &dedupNode{
				clientID: cmd.ClientID,
				entry:    newEntry,
			}
			s.dedup[cmd.ClientID] = node
			heap.Push(&s.expireHeap, node)
		}
	}
	return res
}

func (s *Store) expireSessionsLocked(nowUnixNano int64) {
	ttlNano := int64(SessionTTL)
	// Evict oldest expired sessions from min-heap without scanning active entries.
	for len(s.expireHeap) > 0 && nowUnixNano-s.expireHeap[0].entry.LastActiveUnixNano > ttlNano {
		if popped, ok := heap.Pop(&s.expireHeap).(*dedupNode); ok {
			delete(s.dedup, popped.clientID)
		}
	}
}

// Snapshot serializes the full KV map, client dedup table, and membership
// deterministically for storage in a Raft snapshot body.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Precompute exact serialized byte length so large snapshots allocate once.
	estSize := 4 + 2 + 4 + 4 + 4 // magic + ver + 3x section counts
	keys := make([]string, 0, len(s.data))
	for k, v := range s.data {
		keys = append(keys, k)
		estSize += 4 + len(k) + 4 + len(v)
	}
	clients := make([]string, 0, len(s.dedup))
	for cid, node := range s.dedup {
		clients = append(clients, cid)
		estSize += 4 + len(cid) + 8 + 8 + 4 + 4 + len(node.entry.LastResult.CurrentValue)
	}
	for _, m := range s.membership {
		estSize += 4 + len(m.ID) + 4 + len(m.RaftAddr) + 1
	}

	var buf bytes.Buffer
	buf.Grow(estSize)
	buf.WriteString(snapshotBodyMagic)
	writeU16(&buf, snapshotBodyVer)

	// 1. Deterministic KV map.
	sort.Strings(keys)
	writeU32(&buf, uint32(len(keys))) //nolint:gosec // map count fits uint32
	for _, k := range keys {
		writeBytes(&buf, []byte(k))
		writeBytes(&buf, s.data[k])
	}

	// 2. Deterministic Dedup table.
	sort.Strings(clients)
	writeU32(&buf, uint32(len(clients))) //nolint:gosec // session count fits uint32
	for _, cid := range clients {
		node := s.dedup[cid]
		entry := node.entry
		writeBytes(&buf, []byte(cid))
		writeU64(&buf, entry.LastSeq)
		writeU64(&buf, uint64(entry.LastActiveUnixNano)) //nolint:gosec // preserving signed int64 bits
		buf.WriteByte(byte(entry.LastResult.ErrCode))
		buf.WriteByte(boolByte(entry.LastResult.Deleted))
		buf.WriteByte(boolByte(entry.LastResult.CASMatched))
		buf.WriteByte(boolByte(entry.LastResult.KeyExists))
		writeBytes(&buf, entry.LastResult.CurrentValue)
	}

	// 3. Deterministic cluster membership.
	members := make([]snapshot.Member, len(s.membership))
	copy(members, s.membership)
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	writeU32(&buf, uint32(len(members))) //nolint:gosec // member count fits uint32
	for _, m := range members {
		writeBytes(&buf, []byte(m.ID))
		writeBytes(&buf, []byte(m.RaftAddr))
		buf.WriteByte(byte(m.Role))
	}

	return buf.Bytes(), nil
}

// Restore atomically replaces the KV map, dedup table, and membership from
// serialized snapshot bytes.
func (s *Store) Restore(raw []byte) error {
	r := &byteReader{b: raw}
	magic, err := r.readN(4)
	if err != nil || string(magic) != snapshotBodyMagic {
		return fmt.Errorf("%w: bad magic", ErrCorruptState)
	}
	ver, err := r.readU16()
	if err != nil || ver != snapshotBodyVer {
		return fmt.Errorf("%w: unsupported version %d", ErrCorruptState, ver)
	}

	kvCount, err := r.readU32()
	if err != nil {
		return fmt.Errorf("%w: read kv count: %w", ErrCorruptState, err)
	}
	newData := make(map[string][]byte, kvCount)
	for range kvCount {
		kb, kerr := r.readLenBytes()
		if kerr != nil {
			return fmt.Errorf("%w: read key: %w", ErrCorruptState, kerr)
		}
		vb, verr := r.readLenBytes()
		if verr != nil {
			return fmt.Errorf("%w: read value: %w", ErrCorruptState, verr)
		}
		newData[string(kb)] = vb
	}

	dedupCount, err := r.readU32()
	if err != nil {
		return fmt.Errorf("%w: read dedup count: %w", ErrCorruptState, err)
	}
	newDedup := make(map[string]*dedupNode, dedupCount)
	newHeap := make(dedupMinHeap, 0, dedupCount)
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
		cid := string(cb)
		node := &dedupNode{
			clientID: cid,
			heapIdx:  len(newHeap),
			entry: DedupEntry{
				LastSeq:            seq,
				LastActiveUnixNano: int64(ts), //nolint:gosec // restoring signed int64 bits
				LastResult: ApplyResult{
					ErrCode:      ErrCode(flags[0]),
					Deleted:      flags[1] == 1,
					CASMatched:   flags[2] == 1,
					KeyExists:    flags[3] == 1,
					CurrentValue: curVal,
				},
			},
		}
		newDedup[cid] = node
		newHeap = append(newHeap, node)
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

	s.mu.Lock()
	s.data = newData
	s.dedup = newDedup
	s.expireHeap = newHeap
	s.membership = newMembers
	s.mu.Unlock()
	return nil
}

// EncodeCommand serializes a Command as a protobuf raftkv.v1.Command (§5.5).
func EncodeCommand(cmd Command) ([]byte, error) {
	if cmd.Type < CmdPut || cmd.Type > CmdConfigChange {
		return nil, fmt.Errorf("%w: unknown command type %d", ErrInvalidCommand, cmd.Type)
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
	if rawType < raftkvv1.CommandType_COMMAND_TYPE_PUT || rawType > raftkvv1.CommandType_COMMAND_TYPE_CONFIG_CHANGE {
		return Command{}, fmt.Errorf("%w: unknown command type %d", ErrInvalidCommand, rawType)
	}
	cmdType := CommandType(rawType) //nolint:gosec // range checked [1..5] above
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
	}, nil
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
