package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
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
	a.rt.mu.Lock()
	idx := a.rt.appliedIdx
	a.rt.mu.Unlock()
	body, err := a.rt.store.Snapshot()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode snapshot: %v", err)
	}
	if snapErr := a.rt.raftNode.Snapshot(ctx, idx, body); snapErr != nil {
		return nil, a.rt.mapRaftError(ctx, snapErr)
	}
	st, err := a.rt.raftNode.Status(ctx)
	if err != nil {
		return nil, a.rt.mapRaftError(ctx, err)
	}
	return &raftkvv1.TriggerSnapshotResponse{
		Index: st.SnapshotIndex,
		Term:  st.Term,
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
