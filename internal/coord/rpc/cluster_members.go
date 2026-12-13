package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
)

type ClusterMembersResponse struct {
	RaftMode       bool             `json:"raft_mode"`
	ClusterID      string           `json:"cluster_id,omitempty"`
	Role           string           `json:"role,omitempty"`
	Term           uint64           `json:"term,omitempty"`
	LeaderID       string           `json:"leader_id,omitempty"`
	LeaderEndpoint string           `json:"leader_endpoint,omitempty"`
	Members        []coordraft.Peer `json:"members,omitempty"`
}

type ClusterMemberChangeRequest struct {
	Op       string `json:"op"` // "add_learner", "promote_voter", "remove_node"
	ID       string `json:"id"`
	Endpoint string `json:"endpoint,omitempty"`
}

type raftMembershipStore interface {
	Node() *coordraft.Node
	ClusterMembers() []coordraft.Peer
	AddLearner(ctx context.Context, id, endpoint string) error
	PromoteVoter(ctx context.Context, id string) error
	RemoveNode(ctx context.Context, id string) error
}

func (s *Server) handleClusterMembers(w http.ResponseWriter, r *http.Request) {
	ms, ok := s.store.(raftMembershipStore)
	if !ok {
		if r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, ClusterMembersResponse{RaftMode: false, ClusterID: s.clusterID})
			return
		}
		http.Error(w, "cluster membership changes require Raft coordinator mode", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		role, term, leaderID, leaderEP, _, _ := ms.Node().Status()
		writeJSON(w, http.StatusOK, ClusterMembersResponse{
			RaftMode:       true,
			ClusterID:      s.clusterID,
			Role:           role.String(),
			Term:           term,
			LeaderID:       leaderID,
			LeaderEndpoint: leaderEP,
			Members:        ms.ClusterMembers(),
		})
	case http.MethodPost:
		if authRoleFromContext(r.Context()) < roleReadWrite {
			http.Error(w, "forbidden: read-write token required", http.StatusForbidden)
			return
		}
		var req ClusterMemberChangeRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
			return
		}
		var err error
		switch strings.ToLower(strings.TrimSpace(req.Op)) {
		case "add_learner":
			err = ms.AddLearner(r.Context(), req.ID, req.Endpoint)
		case "promote_voter":
			err = ms.PromoteVoter(r.Context(), req.ID)
		case "remove_node":
			err = ms.RemoveNode(r.Context(), req.ID)
		default:
			http.Error(w, fmt.Sprintf("unsupported op %q (expected add_learner, promote_voter, or remove_node)", req.Op), http.StatusBadRequest)
			return
		}
		if err != nil {
			if ep, hasHint := coord.LeaderEndpointFromError(err); hasHint {
				w.Header().Set("X-Coord-Leader", ep)
			}
			status := httpStatusOf(err)
			if errors.Is(err, coordraft.ErrConfChangeInProgress) {
				status = http.StatusConflict
			} else if errors.Is(err, coordraft.ErrInvalidConfChange) {
				status = http.StatusBadRequest
			}
			http.Error(w, err.Error(), status)
			return
		}
		role, term, leaderID, leaderEP, _, _ := ms.Node().Status()
		writeJSON(w, http.StatusOK, ClusterMembersResponse{
			RaftMode:       true,
			ClusterID:      s.clusterID,
			Role:           role.String(),
			Term:           term,
			LeaderID:       leaderID,
			LeaderEndpoint: leaderEP,
			Members:        ms.ClusterMembers(),
		})
	default:
		http.Error(w, "GET or POST required", http.StatusMethodNotAllowed)
	}
}
