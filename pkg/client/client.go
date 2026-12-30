// Package client provides a fault-tolerant Go client library for RaftKV
// with automatic leader discovery, LeaderHint redirection, bounded
// exponential backoff with full jitter, and idempotent retry sessions.
package client

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

const (
	defaultBaseBackoff     = 50 * time.Millisecond
	defaultMaxBackoff      = 2 * time.Second
	defaultMaxAttempts     = 10
	defaultMaxMessageBytes = 16 * 1024 * 1024 // covers default and larger max_value_bytes Put/CAS/Get
)

// ErrNoSeeds indicates no cluster seed addresses were provided.
var ErrNoSeeds = errors.New("client: at least one seed address is required")

// ErrTxnAborted indicates a client-side transaction was aborted before commit.
var ErrTxnAborted = errors.New("client: transaction aborted")

// Options configures a RaftKV Client.
type Options struct {
	Addrs           []string
	ClientID        string
	DialCreds       credentials.TransportCredentials
	PerRPCCreds     credentials.PerRPCCredentials
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	MaxAttempts     int
	RPCTimeout      time.Duration
	MaxMessageBytes int
	SeedRand        uint64
	ExtraDialOpts   []grpc.DialOption
}

// CASResult holds the deterministic outcome of a CompareAndSwap operation.
type CASResult struct {
	Swapped      bool
	KeyExists    bool
	CurrentValue []byte
	Deduplicated bool
}

// KVPair represents a key-value entry returned by ordered range or prefix scans.
type KVPair struct {
	Key   string
	Value []byte
}

// ScanOptions configures a linearizable Scan or ScanPrefix query.
type ScanOptions struct {
	StartKey           string
	EndKey             string
	Limit              uint32
	MaxBytes           uint32
	Cursor             string
	Reverse            bool
	ConsistentSnapshot bool
}

// ScanResult holds a single bounded page of ordered KV pairs plus pagination metadata.
type ScanResult struct {
	Items      []KVPair
	NextCursor string
	HasMore    bool
	ReadIndex  uint64
}

// TxnResult holds the deterministic outcome of an atomic multi-key transaction.
type TxnResult struct {
	Succeeded    bool
	AppliedOps   uint64
	Deduplicated bool
	FailedKey    string
}

// Txn buffers preconditions and multi-key mutations locally before submitting
// them as one atomic linearizable Raft transaction on Commit.
type Txn struct {
	client     *Client
	conditions []*raftkvv1.TxnCondition
	ops        []*raftkvv1.TxnOp
	aborted    bool
	committed  bool
}

// BeginTxn starts a new buffered multi-key atomic transaction bound to c.
func (c *Client) BeginTxn() *Txn {
	return &Txn{client: c}
}

// IfExists requires key to exist before mutations execute.
func (t *Txn) IfExists(key string) *Txn {
	t.conditions = append(t.conditions, &raftkvv1.TxnCondition{
		Key:            key,
		Target:         raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_EXISTS,
		ExpectedExists: true,
	})
	return t
}

// IfAbsent requires key to not exist before mutations execute.
func (t *Txn) IfAbsent(key string) *Txn {
	t.conditions = append(t.conditions, &raftkvv1.TxnCondition{
		Key:            key,
		Target:         raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_EXISTS,
		ExpectedExists: false,
	})
	return t
}

// IfValue requires key to exist with exact byte value expected.
func (t *Txn) IfValue(key string, expected []byte) *Txn {
	cp := make([]byte, len(expected))
	copy(cp, expected)
	t.conditions = append(t.conditions, &raftkvv1.TxnCondition{
		Key:           key,
		Target:        raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_VALUE,
		ExpectedValue: cp,
	})
	return t
}

// Put stages a key write inside the transaction.
func (t *Txn) Put(key string, value []byte) *Txn {
	cp := make([]byte, len(value))
	copy(cp, value)
	t.ops = append(t.ops, &raftkvv1.TxnOp{
		Type:  raftkvv1.TxnOpType_TXN_OP_TYPE_PUT,
		Key:   key,
		Value: cp,
	})
	return t
}

// Delete stages a key deletion inside the transaction.
func (t *Txn) Delete(key string) *Txn {
	t.ops = append(t.ops, &raftkvv1.TxnOp{
		Type: raftkvv1.TxnOpType_TXN_OP_TYPE_DELETE,
		Key:  key,
	})
	return t
}

// Abort discards staged operations without contacting the cluster.
func (t *Txn) Abort() {
	t.aborted = true
	t.conditions = nil
	t.ops = nil
}

// Commit submits all staged conditions and mutations as one atomic Raft entry
// with full-jitter retries reusing (client_id, seq).
func (t *Txn) Commit(ctx context.Context) (TxnResult, error) {
	if t.aborted {
		return TxnResult{}, ErrTxnAborted
	}
	if t.committed {
		return TxnResult{}, errors.New("client: transaction already committed")
	}
	t.committed = true
	return t.client.CommitTxn(ctx, t.conditions, t.ops)
}

// CommitTxn executes a slice of protobuf TxnConditions and TxnOps atomically.
func (c *Client) CommitTxn(ctx context.Context, conditions []*raftkvv1.TxnCondition, ops []*raftkvv1.TxnOp) (TxnResult, error) {
	if err := c.acquireWriteSlot(ctx); err != nil {
		return TxnResult{}, err
	}
	defer c.releaseWriteSlot()

	seq := c.seq.Add(1)
	var out TxnResult
	err := c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.Txn(callCtx, &raftkvv1.TxnRequest{
			Conditions: conditions,
			Ops:        ops,
			ClientId:   c.clientID,
			Seq:        seq,
		})
		if callErr != nil {
			return callErr
		}
		out = TxnResult{
			Succeeded:    resp.GetSucceeded(),
			AppliedOps:   resp.GetAppliedOps(),
			Deduplicated: resp.GetDeduplicated(),
			FailedKey:    resp.GetFailedKey(),
		}
		return nil
	})
	return out, err
}

// Stats captures cumulative client-side request, retry, error, and latency counters.
type Stats struct {
	Requests          uint64
	Retries           uint64
	Errors            uint64
	TotalLatencyNanos int64
}

// Client is a thread-safe RaftKV client with leader caching, redirect
// following, and exactly-once retry semantics via (client_id, seq).
type Client struct {
	seeds         []string
	clientID      string
	seq           atomic.Uint64
	reqsStat      atomic.Uint64
	retriesStat   atomic.Uint64
	errorsStat    atomic.Uint64
	latencyNsStat atomic.Int64
	baseBackoff   time.Duration
	maxBackoff    time.Duration
	maxAttempts   int
	rpcTimeout    time.Duration

	dialCreds   credentials.TransportCredentials
	perRPCCreds credentials.PerRPCCredentials
	extraOpts   []grpc.DialOption

	maxMessageBytes int
	rngMu           sync.Mutex
	rng             *rand.Rand

	// Serializes mutating operations per client instance so (client_id, seq)
	// never arrives out-of-order at the leader under concurrent callers.
	writeSem chan struct{}

	mu         sync.Mutex
	closed     bool
	leaderAddr string
	seedIdx    int
	seedSet    map[string]struct{}
	nodeAddrs  map[string]string
	badAddrs   map[string]time.Time
	conns      map[string]*grpc.ClientConn
}

// New creates a RaftKV Client targeting opts.Addrs. Call Close() when done.
func New(opts Options) (*Client, error) {
	if len(opts.Addrs) == 0 {
		return nil, ErrNoSeeds
	}
	seeds := make([]string, 0, len(opts.Addrs))
	for _, a := range opts.Addrs {
		if a != "" {
			seeds = append(seeds, a)
		}
	}
	if len(seeds) == 0 {
		return nil, ErrNoSeeds
	}

	cid := opts.ClientID
	if cid == "" {
		var err error
		cid, err = randomUUIDv4()
		if err != nil {
			return nil, fmt.Errorf("client: generate client_id: %w", err)
		}
	}

	baseBackoff := opts.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultBaseBackoff
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxBackoff
	}
	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	rpcTimeout := opts.RPCTimeout
	if rpcTimeout <= 0 {
		rpcTimeout = 5 * time.Second
	}
	maxMsgBytes := opts.MaxMessageBytes
	if maxMsgBytes <= 0 {
		maxMsgBytes = defaultMaxMessageBytes
	}
	dialCreds := opts.DialCreds
	if dialCreds == nil {
		dialCreds = insecure.NewCredentials()
	}

	var rng *rand.Rand
	if opts.SeedRand != 0 {
		rng = rand.New(rand.NewPCG(opts.SeedRand, opts.SeedRand^0x9e3779b97f4a7c15)) //nolint:gosec // jitter seed, not crypto
	} else {
		rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // backoff jitter, not crypto
	}

	seedSet := make(map[string]struct{}, len(seeds))
	for _, s := range seeds {
		seedSet[s] = struct{}{}
	}

	return &Client{
		seeds:           seeds,
		clientID:        cid,
		baseBackoff:     baseBackoff,
		maxBackoff:      maxBackoff,
		maxAttempts:     maxAttempts,
		rpcTimeout:      rpcTimeout,
		maxMessageBytes: maxMsgBytes,
		dialCreds:       dialCreds,
		perRPCCreds:     opts.PerRPCCreds,
		extraOpts:       append([]grpc.DialOption(nil), opts.ExtraDialOpts...),
		rng:             rng,
		writeSem:        make(chan struct{}, 1),
		leaderAddr:      seeds[0],
		seedSet:         seedSet,
		nodeAddrs:       make(map[string]string),
		badAddrs:        make(map[string]time.Time),
		conns:           make(map[string]*grpc.ClientConn),
	}, nil
}

// ClientID returns the stable UUID associated with this client session.
func (c *Client) ClientID() string {
	return c.clientID
}

// LeaderAddr returns the currently cached leader address.
func (c *Client) LeaderAddr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderAddr
}

// Close closes all underlying gRPC client connections.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conns := make([]*grpc.ClientConn, 0, len(c.conns))
	for _, conn := range c.conns {
		conns = append(conns, conn)
	}
	c.conns = make(map[string]*grpc.ClientConn)
	c.mu.Unlock()

	var errs []error
	for _, conn := range conns {
		if err := conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Put writes key -> value with automatic leader routing and idempotent retries.
func (c *Client) Put(ctx context.Context, key string, value []byte) (bool, error) {
	if err := c.acquireWriteSlot(ctx); err != nil {
		return false, err
	}
	defer c.releaseWriteSlot()

	seq := c.seq.Add(1)
	var dedup bool
	err := c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.Put(callCtx, &raftkvv1.PutRequest{
			Key:      key,
			Value:    value,
			ClientId: c.clientID,
			Seq:      seq,
		})
		if callErr != nil {
			return callErr
		}
		dedup = resp.GetDeduplicated()
		return nil
	})
	return dedup, err
}

// Get performs a linearizable read for key via Leader ReadIndex.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	var val []byte
	var found bool
	err := c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.Get(callCtx, &raftkvv1.GetRequest{Key: key})
		if callErr != nil {
			return callErr
		}
		val = resp.GetValue()
		found = resp.GetFound()
		return nil
	})
	return val, found, err
}

// Scan returns ordered KV pairs in [opts.StartKey, opts.EndKey) via Leader ReadIndex.
func (c *Client) Scan(ctx context.Context, opts ScanOptions) (ScanResult, error) {
	var out ScanResult
	err := c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.Scan(callCtx, &raftkvv1.ScanRequest{
			StartKey:           opts.StartKey,
			EndKey:             opts.EndKey,
			Limit:              opts.Limit,
			MaxBytes:           opts.MaxBytes,
			Cursor:             opts.Cursor,
			Reverse:            opts.Reverse,
			ConsistentSnapshot: opts.ConsistentSnapshot,
		})
		if callErr != nil {
			return callErr
		}
		items := make([]KVPair, len(resp.GetItems()))
		for i, kv := range resp.GetItems() {
			items[i] = KVPair{Key: kv.GetKey(), Value: kv.GetValue()}
		}
		out = ScanResult{
			Items:      items,
			NextCursor: resp.GetNextCursor(),
			HasMore:    resp.GetHasMore(),
			ReadIndex:  resp.GetReadIndex(),
		}
		return nil
	})
	return out, err
}

// ScanPrefix returns ordered KV pairs starting with prefix via Leader ReadIndex.
func (c *Client) ScanPrefix(ctx context.Context, prefix string, opts ScanOptions) (ScanResult, error) {
	var out ScanResult
	err := c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.ScanPrefix(callCtx, &raftkvv1.ScanPrefixRequest{
			Prefix:             prefix,
			Limit:              opts.Limit,
			MaxBytes:           opts.MaxBytes,
			Cursor:             opts.Cursor,
			Reverse:            opts.Reverse,
			ConsistentSnapshot: opts.ConsistentSnapshot,
		})
		if callErr != nil {
			return callErr
		}
		items := make([]KVPair, len(resp.GetItems()))
		for i, kv := range resp.GetItems() {
			items[i] = KVPair{Key: kv.GetKey(), Value: kv.GetValue()}
		}
		out = ScanResult{
			Items:      items,
			NextCursor: resp.GetNextCursor(),
			HasMore:    resp.GetHasMore(),
			ReadIndex:  resp.GetReadIndex(),
		}
		return nil
	})
	return out, err
}

// ScanAll streams all pages matching opts until complete or fn returns an error.
func (c *Client) ScanAll(ctx context.Context, opts ScanOptions, fn func(KVPair) error) error {
	curOpts := opts
	for {
		res, err := c.Scan(ctx, curOpts)
		if err != nil {
			return err
		}
		for _, item := range res.Items {
			if ferr := fn(item); ferr != nil {
				return ferr
			}
		}
		if !res.HasMore {
			return nil
		}
		curOpts.Cursor = res.NextCursor
	}
}

// Delete removes key with automatic leader routing and idempotent retries.
func (c *Client) Delete(ctx context.Context, key string) (deleted bool, err error) {
	if slotErr := c.acquireWriteSlot(ctx); slotErr != nil {
		return false, slotErr
	}
	defer c.releaseWriteSlot()

	seq := c.seq.Add(1)
	err = c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.Delete(callCtx, &raftkvv1.DeleteRequest{
			Key:      key,
			ClientId: c.clientID,
			Seq:      seq,
		})
		if callErr != nil {
			return callErr
		}
		deleted = resp.GetDeleted()
		return nil
	})
	return deleted, err
}

// CompareAndSwap atomically updates key if its current existence/value matches
// the expected precondition, reusing (client_id, seq) safely across retries.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expected []byte, expectedPresent bool, newValue []byte) (CASResult, error) {
	if err := c.acquireWriteSlot(ctx); err != nil {
		return CASResult{}, err
	}
	defer c.releaseWriteSlot()

	seq := c.seq.Add(1)
	var out CASResult
	err := c.withRetry(ctx, func(callCtx context.Context, kvClient raftkvv1.KVServiceClient) error {
		resp, callErr := kvClient.CompareAndSwap(callCtx, &raftkvv1.CompareAndSwapRequest{
			Key:             key,
			ExpectedValue:   expected,
			ExpectedPresent: expectedPresent,
			NewValue:        newValue,
			ClientId:        c.clientID,
			Seq:             seq,
		})
		if callErr != nil {
			if st, ok := status.FromError(callErr); ok && st.Code() == codes.Aborted {
				for _, det := range st.Details() {
					if casResp, isCAS := det.(*raftkvv1.CompareAndSwapResponse); isCAS {
						out = CASResult{
							Swapped:      false,
							KeyExists:    casResp.GetKeyExists(),
							CurrentValue: casResp.GetCurrentValue(),
							Deduplicated: casResp.GetDeduplicated(),
						}
						return nil
					}
				}
			}
			return callErr
		}
		out = CASResult{
			Swapped:      resp.GetSwapped(),
			KeyExists:    resp.GetKeyExists(),
			CurrentValue: resp.GetCurrentValue(),
			Deduplicated: resp.GetDeduplicated(),
		}
		return nil
	})
	return out, err
}

// Status queries AdminService.Status from targetAddr (or a reachable seed if empty).
func (c *Client) Status(ctx context.Context, targetAddr string) (*raftkvv1.StatusResponse, error) {
	if targetAddr != "" {
		return c.statusFromAddr(ctx, targetAddr)
	}
	var lastErr error
	for _, addr := range c.candidateAddrs() {
		resp, err := c.statusFromAddr(ctx, addr)
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		return nil, errors.New("client: no cluster address available")
	}
	return nil, lastErr
}

func (c *Client) statusFromAddr(ctx context.Context, addr string) (*raftkvv1.StatusResponse, error) {
	conn, err := c.connForAddr(addr)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := c.withCallTimeout(ctx)
	defer cancel()
	resp, err := raftkvv1.NewAdminServiceClient(conn).Status(callCtx, &raftkvv1.StatusRequest{})
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if resp.GetNodeId() != "" {
		c.nodeAddrs[resp.GetNodeId()] = addr
	}
	switch {
	case resp.GetRole() == "leader":
		// Keep the proven reachable address we actually queried instead of
		// overwriting it with an internal/unresolvable advertised client addr.
		c.leaderAddr = addr
	case resp.GetLeaderId() != "" && c.nodeAddrs[resp.GetLeaderId()] != "" && !c.isBadAddrLocked(c.nodeAddrs[resp.GetLeaderId()]):
		c.leaderAddr = c.nodeAddrs[resp.GetLeaderId()]
	case resp.GetLeaderClientAddr() != "" && !c.isBadAddrLocked(resp.GetLeaderClientAddr()):
		c.leaderAddr = resp.GetLeaderClientAddr()
	}
	c.mu.Unlock()
	return resp, nil
}

func (c *Client) acquireWriteSlot(ctx context.Context) error {
	select {
	case c.writeSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) releaseWriteSlot() {
	<-c.writeSem
}

// AddNode adds a node to the cluster (optionally staying a non-voting learner).
func (c *Client) AddNode(ctx context.Context, nodeID, raftAddr string, asLearner bool) ([]*raftkvv1.Member, error) {
	var members []*raftkvv1.Member
	err := c.withAdminRetry(ctx, func(callCtx context.Context, adminClient raftkvv1.AdminServiceClient) error {
		resp, callErr := adminClient.AddNode(callCtx, &raftkvv1.AddNodeRequest{
			NodeId:    nodeID,
			RaftAddr:  raftAddr,
			AsLearner: asLearner,
		})
		if callErr != nil {
			return callErr
		}
		members = resp.GetMembers()
		return nil
	})
	return members, err
}

// RemoveNode removes nodeID from cluster membership.
func (c *Client) RemoveNode(ctx context.Context, nodeID string) ([]*raftkvv1.Member, error) {
	var members []*raftkvv1.Member
	err := c.withAdminRetry(ctx, func(callCtx context.Context, adminClient raftkvv1.AdminServiceClient) error {
		resp, callErr := adminClient.RemoveNode(callCtx, &raftkvv1.RemoveNodeRequest{
			NodeId: nodeID,
		})
		if callErr != nil {
			return callErr
		}
		members = resp.GetMembers()
		return nil
	})
	return members, err
}

// TransferLeadership transfers Raft leadership to targetID (or the most
// caught-up voter when targetID is empty).
func (c *Client) TransferLeadership(ctx context.Context, targetID string) (string, error) {
	var newLeader string
	err := c.withAdminRetry(ctx, func(callCtx context.Context, adminClient raftkvv1.AdminServiceClient) error {
		resp, callErr := adminClient.TransferLeadership(callCtx, &raftkvv1.TransferLeadershipRequest{
			TargetId: targetID,
		})
		if callErr != nil {
			return callErr
		}
		newLeader = resp.GetNewLeaderId()
		return nil
	})
	return newLeader, err
}

// Backup downloads a consistent snapshot binary stream from the cluster leader
// (or a reachable node) and writes it sequentially into dst.
func (c *Client) Backup(ctx context.Context, dst io.Writer) (index, term uint64, err error) {
	if dst == nil {
		return 0, 0, errors.New("client: backup destination writer is required")
	}
	addr := c.pickTarget()
	conn, err := c.connForAddr(addr)
	if err != nil {
		return 0, 0, err
	}
	stream, err := raftkvv1.NewAdminServiceClient(conn).Backup(ctx, &raftkvv1.BackupRequest{})
	if err != nil {
		return 0, 0, err
	}
	for {
		msg, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return index, term, recvErr
		}
		index = msg.GetIndex()
		term = msg.GetTerm()
		if len(msg.GetChunk()) > 0 {
			if _, wErr := dst.Write(msg.GetChunk()); wErr != nil {
				return index, term, wErr
			}
		}
	}
	return index, term, nil
}

func (c *Client) withAdminRetry(ctx context.Context, fn func(context.Context, raftkvv1.AdminServiceClient) error) error {
	return c.retryLoop(ctx, func(callCtx context.Context, conn *grpc.ClientConn) error {
		return fn(callCtx, raftkvv1.NewAdminServiceClient(conn))
	})
}

func (c *Client) withRetry(ctx context.Context, fn func(context.Context, raftkvv1.KVServiceClient) error) error {
	return c.retryLoop(ctx, func(callCtx context.Context, conn *grpc.ClientConn) error {
		return fn(callCtx, raftkvv1.NewKVServiceClient(conn))
	})
}

func (c *Client) retryLoop(ctx context.Context, fn func(context.Context, *grpc.ClientConn) error) error {
	start := time.Now()
	c.reqsStat.Add(1)
	defer func() {
		c.latencyNsStat.Add(time.Since(start).Nanoseconds())
	}()

	var lastErr error
	for attempt := range c.maxAttempts {
		if attempt > 0 {
			c.retriesStat.Add(1)
		}
		if ctx.Err() != nil {
			c.errorsStat.Add(1)
			return ctx.Err()
		}
		addr := c.pickTarget()
		conn, err := c.connForAddr(addr)
		if err != nil {
			lastErr = err
			c.rotateTarget(addr)
		} else {
			callCtx, cancel := c.withCallTimeout(ctx)
			callErr := fn(callCtx, conn)
			cancel()
			if callErr == nil {
				return nil
			}
			lastErr = callErr
			if !isRetryableRPCError(callErr) {
				c.errorsStat.Add(1)
				return callErr
			}
			c.updateLeaderFromErr(ctx, addr, callErr)
		}

		if attempt+1 == c.maxAttempts {
			break
		}
		wait := c.fullJitterBackoff(attempt)
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			c.errorsStat.Add(1)
			return ctx.Err()
		}
	}
	if lastErr != nil {
		c.errorsStat.Add(1)
	}
	return lastErr
}

// Stats returns a point-in-time snapshot of client request, retry, error, and latency counters.
func (c *Client) Stats() Stats {
	return Stats{
		Requests:          c.reqsStat.Load(),
		Retries:           c.retriesStat.Load(),
		Errors:            c.errorsStat.Load(),
		TotalLatencyNanos: c.latencyNsStat.Load(),
	}
}

func (c *Client) pickTarget() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaderAddr != "" {
		return c.leaderAddr
	}
	n := len(c.seeds)
	for range n {
		addr := c.seeds[c.seedIdx%n]
		c.seedIdx++
		if !c.isBadAddrLocked(addr) {
			return addr
		}
	}
	addr := c.seeds[c.seedIdx%n]
	c.seedIdx++
	return addr
}

func (c *Client) rotateTarget(failedAddr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaderAddr == failedAddr {
		c.leaderAddr = ""
	}
	c.seedIdx++
}

func (c *Client) candidateAddrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]struct{}, len(c.seeds)+1)
	out := make([]string, 0, len(c.seeds)+1)
	if c.leaderAddr != "" {
		seen[c.leaderAddr] = struct{}{}
		out = append(out, c.leaderAddr)
	}
	for _, s := range c.seeds {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

const (
	badAddrTTL = 30 * time.Second
	badSeedTTL = 500 * time.Millisecond
)

func (c *Client) isBadAddrLocked(addr string) bool {
	exp, ok := c.badAddrs[addr]
	if !ok {
		return false
	}
	if time.Now().After(exp) {
		delete(c.badAddrs, addr)
		return false
	}
	return true
}

func (c *Client) markBadAddr(addr string) {
	if addr == "" {
		return
	}
	var deadConn *grpc.ClientConn
	c.mu.Lock()
	if _, isSeed := c.seedSet[addr]; isSeed {
		c.badAddrs[addr] = time.Now().Add(badSeedTTL)
	} else {
		c.badAddrs[addr] = time.Now().Add(badAddrTTL)
	}
	if conn, ok := c.conns[addr]; ok {
		delete(c.conns, addr)
		deadConn = conn
	}
	if c.leaderAddr == addr {
		c.leaderAddr = ""
	}
	c.mu.Unlock()

	if deadConn != nil {
		if err := deadConn.Close(); err != nil {
			// Best-effort teardown of an unreachable channel; caller retries via healthy seeds.
			return
		}
	}
}

func hostResolvable(ctx context.Context, addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return true
	}
	if host == "" || net.ParseIP(host) != nil {
		return true
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	addrs, lookupErr := net.DefaultResolver.LookupHost(lookupCtx, host)
	return lookupErr == nil && len(addrs) > 0
}

func (c *Client) updateLeaderFromErr(ctx context.Context, failedAddr string, err error) {
	st, ok := status.FromError(err)
	if ok && (st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded) {
		c.markBadAddr(failedAddr)
	}
	if ok && st.Code() == codes.FailedPrecondition {
		for _, det := range st.Details() {
			hint, isHint := det.(*raftkvv1.LeaderHint)
			if !isHint {
				continue
			}
			if hint.GetLeaderId() != "" {
				c.mu.Lock()
				knownAddr := c.nodeAddrs[hint.GetLeaderId()]
				knownOK := knownAddr != "" && knownAddr != failedAddr && !c.isBadAddrLocked(knownAddr)
				if knownOK {
					c.leaderAddr = knownAddr
					c.mu.Unlock()
					return
				}
				c.mu.Unlock()
			}
			hintAddr := hint.GetLeaderClientAddr()
			if hintAddr != "" && hintAddr != failedAddr {
				c.mu.Lock()
				alreadyBad := c.isBadAddrLocked(hintAddr)
				c.mu.Unlock()
				if !alreadyBad && hostResolvable(ctx, hintAddr) {
					c.mu.Lock()
					c.leaderAddr = hintAddr
					if hint.GetLeaderId() != "" {
						c.nodeAddrs[hint.GetLeaderId()] = hintAddr
					}
					c.mu.Unlock()
					return
				}
				c.markBadAddr(hintAddr)
			}
		}
	}

	// Probe seeds briefly so unresolvable hints, unknown node_id hints, or leader crashes discover the active leader.
	c.rotateTarget(failedAddr)
	probeCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	for _, s := range c.seeds {
		if s == failedAddr {
			continue
		}
		resp, sErr := c.statusFromAddr(probeCtx, s)
		if sErr == nil && resp.GetRole() == "leader" {
			return
		}
	}
}

func (c *Client) fullJitterBackoff(attempt int) time.Duration {
	ceiling := c.baseBackoff << min(attempt, 10)
	if ceiling > c.maxBackoff || ceiling <= 0 {
		ceiling = c.maxBackoff
	}
	c.rngMu.Lock()
	jitter := time.Duration(c.rng.Int64N(int64(ceiling) + 1))
	c.rngMu.Unlock()
	return jitter
}

func (c *Client) withCallTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok || c.rpcTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.rpcTimeout)
}

func (c *Client) connForAddr(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("client: closed")
	}
	if conn, ok := c.conns[addr]; ok {
		return conn, nil
	}
	opts := make([]grpc.DialOption, 0, 7+len(c.extraOpts))
	opts = append(opts,
		grpc.WithTransportCredentials(c.dialCreds),
		grpc.WithInitialWindowSize(4<<20),
		grpc.WithInitialConnWindowSize(8<<20),
		grpc.WithWriteBufferSize(256<<10),
		grpc.WithReadBufferSize(256<<10),
		grpc.WithInitialWindowSize(4<<20),
		grpc.WithInitialConnWindowSize(8<<20),
		grpc.WithWriteBufferSize(256<<10),
		grpc.WithReadBufferSize(256<<10),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(c.maxMessageBytes),
			grpc.MaxCallSendMsgSize(c.maxMessageBytes),
		),
	)
	if c.perRPCCreds != nil {
		opts = append(opts, grpc.WithPerRPCCredentials(c.perRPCCreds))
	}
	opts = append(opts, c.extraOpts...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("client: dial %s: %w", addr, err)
	}
	c.conns[addr] = conn
	return conn, nil
}

func isRetryableRPCError(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return true
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	case codes.FailedPrecondition:
		if strings.Contains(st.Message(), "consistent snapshot") {
			return false
		}
		return true
	default:
		return false
	}
}

func randomUUIDv4() (string, error) {
	var b [16]byte
	if _, err := crand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	), nil
}
