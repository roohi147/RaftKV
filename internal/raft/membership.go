package raft

import (
	"context"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/wal"
)

func (n *Node) handleConfigChange(m configChangeInbound) {
	if n.role != RoleLeader {
		m.reply <- proposeReply{err: ErrNotLeader}
		return
	}
	if n.leadTransferee != "" {
		m.reply <- proposeReply{err: ErrTransferringLeadership}
		return
	}
	// Dissertation §4.1: allow at most one uncommitted configuration change at a time.
	if n.pendingConfigIdx > n.commitIndex {
		m.reply <- proposeReply{err: ErrConfigChangePending}
		return
	}
	// Dissertation §4.1 known bug fix: leader must have committed an entry in its
	// current term before proposing any configuration change.
	commitTerm, ok := n.termAt(n.commitIndex)
	if !ok || n.commitIndex == 0 || commitTerm != n.currentTerm {
		m.reply <- proposeReply{err: ErrNoCurrentTermCommit}
		return
	}

	if err := validateConfigChange(n.members, m.cc); err != nil {
		m.reply <- proposeReply{err: err}
		return
	}

	data, err := MarshalConfigChange(m.cc)
	if err != nil {
		m.reply <- proposeReply{err: err}
		return
	}

	lastIdx, _ := n.lastLogIndexAndTerm()
	idx := lastIdx + 1
	term := n.currentTerm
	entry := wal.Entry{
		Index:             idx,
		Term:              term,
		Kind:              wal.EntryConfigChange,
		TimestampUnixNano: n.cfg.Clock.Now().UnixNano(),
		Data:              data,
	}
	// Dissertation §4.1: configuration change takes effect immediately when appended.
	if err := n.appendLocalEntries([]wal.Entry{entry}); err != nil {
		n.failStop(err)
		m.reply <- proposeReply{err: n.terminalErr()}
		return
	}

	switch m.cc.Op {
	case ConfigAddLearner:
		n.nextIndex[m.cc.NodeID] = idx
		n.matchIndex[m.cc.NodeID] = 0
		n.inflight[m.cc.NodeID] = 0
		delete(n.snapInflight, m.cc.NodeID)
	case ConfigRemoveNode:
		delete(n.nextIndex, m.cc.NodeID)
		delete(n.matchIndex, m.cc.NodeID)
		delete(n.inflight, m.cc.NodeID)
		delete(n.snapInflight, m.cc.NodeID)
		delete(n.lastPeerAck, m.cc.NodeID)
		if m.cc.NodeID == n.cfg.ID {
			n.pendingSelfRemove = idx
		}
	}

	n.proposeWaiters[idx] = proposeWaiter{term: term, reply: m.reply}
	n.advanceCommitIndex()
	n.replicateToAll(false)
}

func (n *Node) handleTransferLeadership(m transferInbound) {
	if n.role != RoleLeader {
		m.reply <- transferReply{err: ErrNotLeader}
		return
	}
	if n.leadTransferee != "" {
		m.reply <- transferReply{err: ErrTransferringLeadership}
		return
	}

	target := m.targetID
	if target == n.cfg.ID {
		m.reply <- transferReply{leaderID: n.cfg.ID}
		return
	}
	if target == "" {
		var bestMatch uint64
		for _, peer := range n.votingPeers() {
			if target == "" || n.matchIndex[peer.ID] > bestMatch {
				target = peer.ID
				bestMatch = n.matchIndex[peer.ID]
			}
		}
	}
	if target == "" || target == n.cfg.ID || !n.isVoter(target) {
		m.reply <- transferReply{err: ErrInvalidTransferTarget}
		return
	}

	n.leadTransferee = target
	n.transferReply = m.reply

	lastIdx, _ := n.lastLogIndexAndTerm()
	if n.matchIndex[target] >= lastIdx {
		n.sendTimeoutNowAsync(target, n.currentTerm)
		return
	}
	n.replicateToPeer(target, false)
}

func (n *Node) handleTimeoutNow(req *raftkvv1.TimeoutNowRequest) *raftkvv1.TimeoutNowResponse {
	if req.GetTerm() > n.currentTerm {
		n.stepDown(req.GetTerm())
	}
	if req.GetTerm() < n.currentTerm {
		return &raftkvv1.TimeoutNowResponse{Term: n.currentTerm}
	}
	resp := &raftkvv1.TimeoutNowResponse{Term: n.currentTerm}
	// Dissertation §3.10: start an immediate real election without waiting for PreVote.
	if n.role != RoleLeader && n.isVoter(n.cfg.ID) {
		n.startElection()
	}
	return resp
}

func (n *Node) sendTimeoutNowAsync(peerID string, term uint64) {
	req := &raftkvv1.TimeoutNowRequest{
		Term:     term,
		LeaderId: n.cfg.ID,
	}
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		_, err := n.cfg.Transport.SendTimeoutNow(ctx, peerID, req)
		select {
		case n.rpcRespCh <- tnRespMsg{peerID: peerID, err: err}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) resolveTransferWaiter(newLeader string) {
	if n.transferReply == nil || newLeader == "" || newLeader == n.cfg.ID {
		return
	}
	ch := n.transferReply
	n.transferReply = nil
	n.leadTransferee = ""
	ch <- transferReply{leaderID: newLeader}
}

func (n *Node) failTransferWaiter(err error) {
	if n.transferReply == nil {
		return
	}
	ch := n.transferReply
	n.transferReply = nil
	n.leadTransferee = ""
	ch <- transferReply{err: err}
}

func (n *Node) applyConfigEntry(e wal.Entry) {
	cc, err := UnmarshalConfigChange(e.Data)
	if err != nil {
		n.cfg.Logger.Error("raft: unmarshal config change failed",
			"node_id", n.cfg.ID,
			"term", n.currentTerm,
			"role", n.role.String(),
			"index", e.Index,
			"err", err,
		)
		return
	}
	prev := n.members
	n.pendingConfigIdx = e.Index
	n.members = applyChangeToSlice(prev, cc)
	n.syncTransportPeers(prev)
}

func (n *Node) rebuildMembership() {
	prev := n.members
	next := cloneMembers(n.baseMembers)
	var latestCfgIdx uint64
	for _, e := range n.entries {
		if e.Kind != wal.EntryConfigChange {
			continue
		}
		cc, err := UnmarshalConfigChange(e.Data)
		if err != nil {
			continue
		}
		latestCfgIdx = e.Index
		next = applyChangeToSlice(next, cc)
	}
	n.pendingConfigIdx = latestCfgIdx
	n.members = next
	n.syncTransportPeers(prev)
}

func (n *Node) membersUpToIndex(index uint64) []snapshot.Member {
	next := cloneMembers(n.baseMembers)
	for _, e := range n.entries {
		if e.Index > index {
			break
		}
		if e.Kind != wal.EntryConfigChange {
			continue
		}
		cc, err := UnmarshalConfigChange(e.Data)
		if err != nil {
			continue
		}
		next = applyChangeToSlice(next, cc)
	}
	return next
}

func (n *Node) syncTransportPeers(prev []snapshot.Member) {
	curMap := make(map[string]string, len(n.members))
	for _, m := range n.members {
		if m.ID == n.cfg.ID {
			continue
		}
		curMap[m.ID] = m.RaftAddr
		if m.RaftAddr != "" {
			n.cfg.Transport.AddPeer(m.ID, m.RaftAddr)
		}
	}
	for _, m := range prev {
		if m.ID == n.cfg.ID {
			continue
		}
		if _, ok := curMap[m.ID]; !ok {
			n.cfg.Transport.RemovePeer(m.ID)
		}
	}
}

func validateConfigChange(members []snapshot.Member, cc ConfigChange) error {
	switch cc.Op {
	case ConfigAddLearner:
		if cc.NodeID == "" || cc.RaftAddr == "" {
			return ErrMemberNotFound
		}
		for _, m := range members {
			if m.ID == cc.NodeID {
				return ErrMemberExists
			}
		}
		return nil
	case ConfigPromoteLearner:
		for _, m := range members {
			if m.ID == cc.NodeID {
				if m.Role == snapshot.MemberVoter {
					return ErrMemberExists
				}
				return nil
			}
		}
		return ErrMemberNotFound
	case ConfigRemoveNode:
		found := false
		voters := 0
		isTargetVoter := false
		for _, m := range members {
			if m.Role == snapshot.MemberVoter {
				voters++
			}
			if m.ID == cc.NodeID {
				found = true
				isTargetVoter = m.Role == snapshot.MemberVoter
			}
		}
		if !found {
			return ErrMemberNotFound
		}
		if isTargetVoter && voters <= 1 {
			return ErrRemoveLastVoter
		}
		return nil
	default:
		return ErrMemberNotFound
	}
}

func applyChangeToSlice(members []snapshot.Member, cc ConfigChange) []snapshot.Member {
	switch cc.Op {
	case ConfigAddLearner:
		for _, m := range members {
			if m.ID == cc.NodeID {
				return members
			}
		}
		return append(members, snapshot.Member{
			ID:       cc.NodeID,
			RaftAddr: cc.RaftAddr,
			Role:     snapshot.MemberLearner,
		})
	case ConfigPromoteLearner:
		out := cloneMembers(members)
		for i := range out {
			if out[i].ID == cc.NodeID {
				out[i].Role = snapshot.MemberVoter
			}
		}
		return out
	case ConfigRemoveNode:
		out := make([]snapshot.Member, 0, len(members))
		for _, m := range members {
			if m.ID != cc.NodeID {
				out = append(out, m)
			}
		}
		return out
	default:
		return members
	}
}
