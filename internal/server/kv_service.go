package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/storage"
	"github.com/roohi147/raftkv/internal/transport"
)

const (
	defaultScanLimit     = 1000
	maxScanLimit         = 10000
	defaultScanMaxBytes  = 4 * 1024 * 1024
	scanResponseHeadroom = 64 * 1024
	maxTxnConditions     = 64
	maxTxnOps            = 64
)

type kvServiceServer struct {
	raftkvv1.UnimplementedKVServiceServer
	rt *NodeRuntime
}

func (s *kvServiceServer) validateKey(key string) error {
	if key == "" {
		return status.Error(codes.InvalidArgument, "key must not be empty")
	}
	if len(key) > s.rt.cfg.MaxKeyBytes {
		return status.Errorf(codes.InvalidArgument, "key exceeds max_key_bytes (%d > %d)", len(key), s.rt.cfg.MaxKeyBytes)
	}
	return nil
}

func (s *kvServiceServer) validateValue(val []byte) error {
	if len(val) > s.rt.cfg.MaxValueBytes {
		return status.Errorf(codes.InvalidArgument, "value exceeds max_value_bytes (%d > %d)", len(val), s.rt.cfg.MaxValueBytes)
	}
	return nil
}

func (s *kvServiceServer) withRequestDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline || s.rt.cfg.RequestTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, s.rt.cfg.RequestTimeout)
}

func (s *kvServiceServer) Put(ctx context.Context, req *raftkvv1.PutRequest) (*raftkvv1.PutResponse, error) {
	if err := s.validateKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := s.validateValue(req.GetValue()); err != nil {
		return nil, err
	}
	opCtx, cancel := s.withRequestDeadline(ctx)
	defer cancel()

	res, err := s.rt.proposeAndApply(opCtx, kv.Command{
		Type:     kv.CmdPut,
		ClientID: req.GetClientId(),
		Seq:      req.GetSeq(),
		Key:      req.GetKey(),
		Value:    req.GetValue(),
	})
	if err != nil {
		return nil, err
	}
	if mapErr := mapApplyErrCode(res.ErrCode); mapErr != nil {
		return nil, mapErr
	}
	return &raftkvv1.PutResponse{Deduplicated: res.Deduplicated}, nil
}

func (s *kvServiceServer) Get(ctx context.Context, req *raftkvv1.GetRequest) (*raftkvv1.GetResponse, error) {
	if err := s.validateKey(req.GetKey()); err != nil {
		return nil, err
	}
	opCtx, cancel := s.withRequestDeadline(ctx)
	defer cancel()

	readIdx, err := s.rt.raftNode.ReadIndex(opCtx)
	if err != nil {
		return nil, s.rt.mapRaftError(opCtx, err)
	}
	if err := s.rt.waitApplied(opCtx, readIdx); err != nil {
		return nil, err
	}

	val, ok := s.rt.store.Get(req.GetKey())
	return &raftkvv1.GetResponse{
		Value: val,
		Found: ok,
	}, nil
}

func (s *kvServiceServer) Delete(ctx context.Context, req *raftkvv1.DeleteRequest) (*raftkvv1.DeleteResponse, error) {
	if err := s.validateKey(req.GetKey()); err != nil {
		return nil, err
	}
	opCtx, cancel := s.withRequestDeadline(ctx)
	defer cancel()

	res, err := s.rt.proposeAndApply(opCtx, kv.Command{
		Type:     kv.CmdDelete,
		ClientID: req.GetClientId(),
		Seq:      req.GetSeq(),
		Key:      req.GetKey(),
	})
	if err != nil {
		return nil, err
	}
	if mapErr := mapApplyErrCode(res.ErrCode); mapErr != nil {
		return nil, mapErr
	}
	return &raftkvv1.DeleteResponse{
		Deleted:      res.Deleted,
		Deduplicated: res.Deduplicated,
	}, nil
}

func (s *kvServiceServer) CompareAndSwap(ctx context.Context, req *raftkvv1.CompareAndSwapRequest) (*raftkvv1.CompareAndSwapResponse, error) {
	if err := s.validateKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := s.validateValue(req.GetExpectedValue()); err != nil {
		return nil, err
	}
	if err := s.validateValue(req.GetNewValue()); err != nil {
		return nil, err
	}
	opCtx, cancel := s.withRequestDeadline(ctx)
	defer cancel()

	res, err := s.rt.proposeAndApply(opCtx, kv.Command{
		Type:            kv.CmdCAS,
		ClientID:        req.GetClientId(),
		Seq:             req.GetSeq(),
		Key:             req.GetKey(),
		ExpectedValue:   req.GetExpectedValue(),
		ExpectedPresent: req.GetExpectedPresent(),
		Value:           req.GetNewValue(),
	})
	if err != nil {
		return nil, err
	}
	if mapErr := mapApplyErrCode(res.ErrCode); mapErr != nil {
		return nil, mapErr
	}

	out := &raftkvv1.CompareAndSwapResponse{
		Swapped:      res.CASMatched,
		KeyExists:    res.KeyExists,
		CurrentValue: res.CurrentValue,
		Deduplicated: res.Deduplicated,
	}
	if !res.CASMatched {
		st := status.New(codes.Aborted, "compare-and-swap mismatch")
		if detSt, detErr := st.WithDetails(out); detErr == nil {
			return nil, detSt.Err()
		}
		return nil, st.Err()
	}
	return out, nil
}

func (s *kvServiceServer) Scan(ctx context.Context, req *raftkvv1.ScanRequest) (*raftkvv1.ScanResponse, error) {
	items, nextCursor, hasMore, readIdx, err := s.executeScan(
		ctx,
		"scan",
		req.GetStartKey(),
		req.GetEndKey(),
		"",
		req.GetLimit(),
		req.GetMaxBytes(),
		req.GetCursor(),
		req.GetReverse(),
		req.GetConsistentSnapshot(),
	)
	if err != nil {
		return nil, err
	}
	return &raftkvv1.ScanResponse{
		Items:      items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
		ReadIndex:  readIdx,
	}, nil
}

func (s *kvServiceServer) ScanPrefix(ctx context.Context, req *raftkvv1.ScanPrefixRequest) (*raftkvv1.ScanPrefixResponse, error) {
	items, nextCursor, hasMore, readIdx, err := s.executeScan(
		ctx,
		"prefix",
		"",
		"",
		req.GetPrefix(),
		req.GetLimit(),
		req.GetMaxBytes(),
		req.GetCursor(),
		req.GetReverse(),
		req.GetConsistentSnapshot(),
	)
	if err != nil {
		return nil, err
	}
	return &raftkvv1.ScanPrefixResponse{
		Items:      items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
		ReadIndex:  readIdx,
	}, nil
}

func (s *kvServiceServer) Txn(ctx context.Context, req *raftkvv1.TxnRequest) (*raftkvv1.TxnResponse, error) {
	if len(req.GetConditions()) == 0 && len(req.GetOps()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "transaction must contain at least one condition or operation")
	}
	if len(req.GetConditions()) > maxTxnConditions {
		return nil, status.Errorf(codes.InvalidArgument, "txn conditions exceed maximum %d", maxTxnConditions)
	}
	if len(req.GetOps()) > maxTxnOps {
		return nil, status.Errorf(codes.InvalidArgument, "txn operations exceed maximum %d", maxTxnOps)
	}

	maxPayloadBytes := min(s.rt.cfg.ClientGRPCMaxMessageBytes(), s.rt.cfg.PeerGRPCMaxMessageBytes()) - scanResponseHeadroom
	totalBytes := len(req.GetClientId())
	conds := make([]kv.TxnCondition, len(req.GetConditions()))
	for i, c := range req.GetConditions() {
		if err := s.validateKey(c.GetKey()); err != nil {
			return nil, err
		}
		if err := s.validateValue(c.GetExpectedValue()); err != nil {
			return nil, err
		}
		var target kv.TxnCompareTarget
		switch c.GetTarget() {
		case raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_EXISTS:
			target = kv.TxnCompareExists
		case raftkvv1.TxnCompareTarget_TXN_COMPARE_TARGET_VALUE:
			target = kv.TxnCompareValue
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unsupported txn condition target %d", c.GetTarget())
		}
		totalBytes += len(c.GetKey()) + len(c.GetExpectedValue()) + 16
		conds[i] = kv.TxnCondition{
			Key:            c.GetKey(),
			Target:         target,
			ExpectedExists: c.GetExpectedExists(),
			ExpectedValue:  c.GetExpectedValue(),
		}
	}

	ops := make([]kv.TxnOp, len(req.GetOps()))
	for i, op := range req.GetOps() {
		if err := s.validateKey(op.GetKey()); err != nil {
			return nil, err
		}
		if op.GetType() == raftkvv1.TxnOpType_TXN_OP_TYPE_PUT {
			if err := s.validateValue(op.GetValue()); err != nil {
				return nil, err
			}
		}
		var opType kv.TxnOpType
		switch op.GetType() {
		case raftkvv1.TxnOpType_TXN_OP_TYPE_PUT:
			opType = kv.TxnOpPut
		case raftkvv1.TxnOpType_TXN_OP_TYPE_DELETE:
			opType = kv.TxnOpDelete
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unsupported txn op type %d", op.GetType())
		}
		totalBytes += len(op.GetKey()) + len(op.GetValue()) + 16
		ops[i] = kv.TxnOp{
			Type:  opType,
			Key:   op.GetKey(),
			Value: op.GetValue(),
		}
	}
	if totalBytes > maxPayloadBytes {
		return nil, status.Errorf(codes.InvalidArgument, "transaction payload %d bytes exceeds max %d", totalBytes, maxPayloadBytes)
	}

	opCtx, cancel := s.withRequestDeadline(ctx)
	defer cancel()

	res, err := s.rt.proposeAndApply(opCtx, kv.Command{
		Type:          kv.CmdTxn,
		ClientID:      req.GetClientId(),
		Seq:           req.GetSeq(),
		TxnConditions: conds,
		TxnOps:        ops,
	})
	if err != nil {
		return nil, err
	}
	if mapErr := mapApplyErrCode(res.ErrCode); mapErr != nil {
		return nil, mapErr
	}
	return &raftkvv1.TxnResponse{
		Succeeded:    res.TxnSucceeded,
		AppliedOps:   uint64(res.TxnAppliedOps),
		Deduplicated: res.Deduplicated,
		FailedKey:    res.TxnFailedKey,
	}, nil
}

func (s *kvServiceServer) executeScan(
	ctx context.Context,
	opName, startKey, endKey, prefix string,
	reqLimit, reqMaxBytes uint32,
	cursor string,
	reverse, consistent bool,
) ([]*raftkvv1.KeyValue, string, bool, uint64, error) {
	if len(startKey) > s.rt.cfg.MaxKeyBytes || len(endKey) > s.rt.cfg.MaxKeyBytes || len(prefix) > s.rt.cfg.MaxKeyBytes {
		return nil, "", false, 0, status.Errorf(codes.InvalidArgument, "scan bound exceeds max_key_bytes (%d)", s.rt.cfg.MaxKeyBytes)
	}

	limit := int(reqLimit)
	if limit == 0 {
		limit = defaultScanLimit
	} else if limit > maxScanLimit {
		return nil, "", false, 0, status.Errorf(codes.InvalidArgument, "limit %d exceeds maximum %d", limit, maxScanLimit)
	}

	allowedMaxBytes := max(s.rt.cfg.ClientGRPCMaxMessageBytes()-scanResponseHeadroom, 1024)
	maxBytes := int(reqMaxBytes)
	if maxBytes == 0 {
		maxBytes = min(defaultScanMaxBytes, allowedMaxBytes)
	} else if maxBytes > allowedMaxBytes {
		return nil, "", false, 0, status.Errorf(codes.InvalidArgument, "max_bytes %d exceeds maximum %d", maxBytes, allowedMaxBytes)
	}

	rangeHash := computeScanRangeHash(opName, startKey, endKey, prefix, reverse, consistent)
	var tok scanToken
	if cursor != "" {
		var err error
		tok, err = decodeScanToken(cursor)
		if err != nil || tok.RangeHash != rangeHash || tok.Reverse != reverse || tok.Consistent != consistent {
			return nil, "", false, 0, status.Error(codes.InvalidArgument, "invalid pagination token")
		}
	}

	opCtx, cancel := s.withRequestDeadline(ctx)
	defer cancel()

	var (
		scanRes  storage.ScanResult
		readIdx  uint64
		snapID   uint64
		scanErr  error
		scanOpts = storage.ScanOptions{
			Start:    startKey,
			End:      endKey,
			Prefix:   prefix,
			Cursor:   tok.LastKey,
			Limit:    limit,
			MaxBytes: maxBytes,
			Reverse:  reverse,
		}
	)

	if consistent {
		var sess *scanSnapSession
		if cursor == "" {
			var cerr error
			sess, cerr = s.rt.createScanSnapshot(opCtx)
			if cerr != nil {
				return nil, "", false, 0, cerr
			}
			snapID = sess.id
			readIdx = sess.readIndex
		} else {
			var ok bool
			sess, ok = s.rt.getScanSnapshot(tok.SnapID)
			if !ok {
				return nil, "", false, 0, status.Error(codes.FailedPrecondition, "consistent snapshot expired; restart scan")
			}
			snapID = sess.id
			readIdx = sess.readIndex
		}
		scanRes, scanErr = storage.ScanSnapshotWithOpts(sess.snap, scanOpts)
		if scanErr != nil {
			s.rt.releaseScanSnapshot(snapID)
			return nil, "", false, 0, status.Errorf(codes.Internal, "scan snapshot failed: %v", scanErr)
		}
		if !scanRes.HasMore {
			s.rt.releaseScanSnapshot(snapID)
		}
	} else {
		var rerr error
		readIdx, rerr = s.rt.raftNode.ReadIndex(opCtx)
		if rerr != nil {
			return nil, "", false, 0, s.rt.mapRaftError(opCtx, rerr)
		}
		if werr := s.rt.waitApplied(opCtx, readIdx); werr != nil {
			return nil, "", false, 0, werr
		}
		scanRes, scanErr = s.rt.store.ScanOpts(scanOpts)
		if scanErr != nil {
			return nil, "", false, 0, status.Errorf(codes.Internal, "scan failed: %v", scanErr)
		}
	}

	items := make([]*raftkvv1.KeyValue, len(scanRes.Items))
	for i, kv := range scanRes.Items {
		items[i] = &raftkvv1.KeyValue{
			Key:   kv.Key,
			Value: kv.Value,
		}
	}

	var nextCursor string
	if scanRes.HasMore && scanRes.NextCursor != "" {
		nextCursor = encodeScanToken(scanToken{
			Version:    scanTokenVersion,
			Reverse:    reverse,
			Consistent: consistent,
			ReadIndex:  readIdx,
			SnapID:     snapID,
			RangeHash:  rangeHash,
			LastKey:    scanRes.NextCursor,
		})
	}
	return items, nextCursor, scanRes.HasMore, readIdx, nil
}

func mapApplyErrCode(code kv.ErrCode) error {
	switch code {
	case kv.ErrCodeOK:
		return nil
	case kv.ErrCodeInvalidArg:
		return status.Error(codes.InvalidArgument, "invalid command argument")
	case kv.ErrCodeStaleSeq:
		return status.Error(codes.FailedPrecondition, "stale client sequence number")
	default:
		return status.Errorf(codes.Internal, "unexpected apply error code %d", code)
	}
}

type adminServiceServer struct {
	raftkvv1.UnimplementedAdminServiceServer
	rt *NodeRuntime
}

func (a *adminServiceServer) Status(ctx context.Context, _ *raftkvv1.StatusRequest) (*raftkvv1.StatusResponse, error) {
	st, err := a.rt.raftNode.Status(ctx)
	if err != nil {
		return nil, a.rt.mapRaftError(ctx, err)
	}
	a.rt.cachedTerm.Store(st.Term)
	a.rt.cachedRole.Store(st.Role.String())

	return &raftkvv1.StatusResponse{
		NodeId:           st.ID,
		Role:             st.Role.String(),
		Term:             st.Term,
		LeaderId:         st.LeaderID,
		LeaderClientAddr: a.rt.clientAddrs[st.LeaderID],
		CommitIndex:      st.CommitIndex,
		AppliedIndex:     st.LastApplied,
		LastLogIndex:     st.LastLogIndex,
		LastLogTerm:      st.LastLogTerm,
		Members:          toProtoMembers(st.Members),
	}, nil
}

func (a *adminServiceServer) AddNode(ctx context.Context, req *raftkvv1.AddNodeRequest) (*raftkvv1.AddNodeResponse, error) {
	if req.GetNodeId() == "" || req.GetRaftAddr() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and raft_addr are required")
	}
	members, err := a.rt.raftNode.AddNode(ctx, req.GetNodeId(), req.GetRaftAddr(), req.GetAsLearner())
	if err != nil {
		return nil, a.rt.mapRaftError(ctx, err)
	}
	return &raftkvv1.AddNodeResponse{Members: toProtoMembers(members)}, nil
}

func (a *adminServiceServer) RemoveNode(ctx context.Context, req *raftkvv1.RemoveNodeRequest) (*raftkvv1.RemoveNodeResponse, error) {
	if req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	members, err := a.rt.raftNode.RemoveNode(ctx, req.GetNodeId())
	if err != nil {
		return nil, a.rt.mapRaftError(ctx, err)
	}
	return &raftkvv1.RemoveNodeResponse{Members: toProtoMembers(members)}, nil
}

func (a *adminServiceServer) TransferLeadership(ctx context.Context, req *raftkvv1.TransferLeadershipRequest) (*raftkvv1.TransferLeadershipResponse, error) {
	newLeader, err := a.rt.raftNode.TransferLeadership(ctx, req.GetTargetId())
	if err != nil {
		return nil, a.rt.mapRaftError(ctx, err)
	}
	return &raftkvv1.TransferLeadershipResponse{NewLeaderId: newLeader}, nil
}

func (a *adminServiceServer) TriggerSnapshot(ctx context.Context, _ *raftkvv1.TriggerSnapshotRequest) (*raftkvv1.TriggerSnapshotResponse, error) {
	idx, snapTerm, _, body, err := a.rt.captureStoreSnapshot()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode snapshot: %v", err)
	}
	if snapErr := a.rt.raftNode.Snapshot(ctx, idx, body); snapErr != nil {
		return nil, a.rt.mapRaftError(ctx, snapErr)
	}
	return &raftkvv1.TriggerSnapshotResponse{
		Index: idx,
		Term:  snapTerm,
	}, nil
}

func (a *adminServiceServer) Backup(_ *raftkvv1.BackupRequest, stream raftkvv1.AdminService_BackupServer) error {
	ctx := stream.Context()
	snap, err := a.rt.consistentBackupSnapshot(ctx)
	if err != nil {
		return err
	}
	payload, err := snapshot.EncodeSnapshot(snap)
	if err != nil {
		return status.Errorf(codes.Internal, "encode backup snapshot: %v", err)
	}

	chunkSize := transport.InstallSnapshotChunkSize
	if len(payload) == 0 {
		return stream.Send(&raftkvv1.BackupResponse{
			Index: snap.Header.Index,
			Term:  snap.Header.Term,
			Done:  true,
		})
	}
	for offset := 0; offset < len(payload); offset += chunkSize {
		end := min(offset+chunkSize, len(payload))
		done := end == len(payload)
		if err := stream.Send(&raftkvv1.BackupResponse{
			Index:  snap.Header.Index,
			Term:   snap.Header.Term,
			Chunk:  payload[offset:end],
			Offset: uint64(offset), //nolint:gosec // offset >= 0 from loop bound
			Done:   done,
		}); err != nil {
			return err
		}
	}
	return nil
}

func toProtoMembers(members []snapshot.Member) []*raftkvv1.Member {
	out := make([]*raftkvv1.Member, 0, len(members))
	for _, m := range members {
		role := raftkvv1.MemberRole_MEMBER_ROLE_VOTER
		if m.Role == snapshot.MemberLearner {
			role = raftkvv1.MemberRole_MEMBER_ROLE_LEARNER
		}
		out = append(out, &raftkvv1.Member{
			Id:       m.ID,
			RaftAddr: m.RaftAddr,
			Role:     role,
		})
	}
	return out
}
