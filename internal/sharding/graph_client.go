package sharding

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/SamuelSupe/graphdb/v2/internal/partition"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
	"golang.org/x/sync/errgroup"
)

type GraphRemote struct{ Client *Client }

func (p GraphRemote) Transaction(ctx context.Context, g partition.Group, tenant string, generation int64, identity string) (partition.Transaction, error) {
	var result partition.Transaction
	err := p.Client.JSON(ctx, graphShard(g), http.MethodGet, "/cluster/graph/transactions/"+url.PathEscape(tenant)+"/"+url.PathEscape(identity)+"?generation="+strconv.FormatInt(generation, 10), nil, &result)
	return result, graphRemoteError(err)
}

func (p GraphRemote) Pin(ctx context.Context, g partition.Group, tenant string, generation, version int64, digest, id string) (partition.PinnedView, error) {
	var result partition.PinnedView
	if id != "" {
		err := p.Client.JSON(ctx, graphShard(g), http.MethodGet, "/cluster/graph/pins/"+url.PathEscape(tenant)+"/"+url.PathEscape(id)+"?query="+url.QueryEscape(digest), nil, &result)
		return result, graphRemoteError(err)
	}
	txn, err := newHexToken()
	if err != nil {
		return result, err
	}
	err = p.Action(ctx, g, partition.Action{Operation: "pin", Tenant: tenant, Generation: generation, BaseVersion: version, Digest: digest, Txn: txn}, &result)
	return result, err
}

func graphShard(g partition.Group) Shard {
	return Shard{ID: g.ID, ClusterID: g.ClusterID, Peers: g.Peers}
}

func graphRemoteError(err error) error {
	if err == nil {
		return nil
	}
	var response *HTTPError
	if errors.As(err, &response) {
		var body struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal([]byte(response.Body), &body)
		switch body.Code {
		case "graph_input_expired":
			return errors.Join(partition.ErrInputExpired, err)
		case "reader_not_fresh":
			return errors.Join(partition.ErrVersionNotReady, err)
		case "graph_prepare_snapshot_budget":
			return errors.Join(partition.ErrPrepareSnapshotBudget, partition.ErrShardUnavailable, err)
		case "graph_busy":
			return errors.Join(partition.ErrGraphBusy, err)
		case "graph_layout_changed":
			return errors.Join(storage.ErrConflict, partition.ErrPlacementChanged, err)
		case "partition_corrupt":
			return errors.Join(partition.ErrPartitionCorrupt, err)
		}
		switch response.Status {
		case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
			return errors.Join(storage.ErrInvalidArgument, err)
		case http.StatusConflict:
			return errors.Join(storage.ErrConflict, err)
		case http.StatusNotFound:
			return errors.Join(storage.ErrNotFound, err)
		case http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout:
			return errors.Join(partition.ErrShardUnavailable, err)
		}
		return err
	}
	return errors.Join(partition.ErrShardUnavailable, err)
}

type cachedGraph struct {
	graph partition.Graph
	etag  string
}

func (p GraphRemote) Describe(ctx context.Context, g partition.Group, tenant string) (partition.Graph, error) {
	key := g.ClusterID + "/" + g.ID + "/" + tenant
	p.Client.mu.RLock()
	cached := p.Client.graphDescriptors[key]
	p.Client.mu.RUnlock()
	headers := http.Header{}
	if cached.etag != "" {
		headers.Set("If-None-Match", cached.etag)
	}
	response, err := p.Client.Do(ctx, graphShard(g), http.MethodGet, "/cluster/graph/descriptor/"+url.PathEscape(tenant), nil, headers)
	if err != nil {
		return partition.Graph{}, graphRemoteError(err)
	}
	defer drainAndClose(response.Body)
	if response.StatusCode == http.StatusNotModified {
		return cached.graph, nil
	}
	if response.StatusCode >= 400 {
		if response.StatusCode == http.StatusNotFound {
			p.Client.mu.Lock()
			delete(p.Client.graphDescriptors, key)
			p.Client.mu.Unlock()
		}
		body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if err != nil {
			return partition.Graph{}, graphRemoteError(err)
		}
		return partition.Graph{}, graphRemoteError(&HTTPError{Status: response.StatusCode, Body: string(body)})
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxShardJSONResponseBytes+1))
	if err != nil {
		return partition.Graph{}, graphRemoteError(err)
	}
	if len(body) > maxShardJSONResponseBytes {
		return partition.Graph{}, graphRemoteError(fmt.Errorf("graph descriptor response exceeds %d byte limit", maxShardJSONResponseBytes))
	}
	var result partition.Graph
	if err := json.Unmarshal(body, &result); err != nil {
		return result, err
	}
	if etag := response.Header.Get("ETag"); etag != "" {
		p.Client.mu.Lock()
		if p.Client.graphDescriptors == nil {
			p.Client.graphDescriptors = make(map[string]cachedGraph)
		}
		descCap := p.Client.DescriptorCacheSize
		if descCap <= 0 {
			descCap = 128
		}
		existing, exists := p.Client.graphDescriptors[key]
		if !exists {
			for len(p.Client.graphDescriptors) >= descCap && len(p.Client.graphDescriptorOrd) > 0 {
				evict := p.Client.graphDescriptorOrd[0]
				p.Client.graphDescriptorOrd = p.Client.graphDescriptorOrd[1:]
				delete(p.Client.graphDescriptors, evict)
			}
			p.Client.graphDescriptorOrd = append(p.Client.graphDescriptorOrd, key)
		}
		if !exists || graphNewerOrEqual(result, existing.graph) {
			p.Client.graphDescriptors[key] = cachedGraph{graph: result, etag: etag}
		}
		p.Client.mu.Unlock()
	}
	return result, nil
}

func graphNewerOrEqual(next, cur partition.Graph) bool {
	if next.Generation != cur.Generation {
		return next.Generation > cur.Generation
	}
	if next.Version != cur.Version {
		return next.Version > cur.Version
	}
	if next.LayoutRevision != cur.LayoutRevision {
		return next.LayoutRevision > cur.LayoutRevision
	}
	if next.Sequence != cur.Sequence {
		return next.Sequence > cur.Sequence
	}
	return next.CatalogVersion >= cur.CatalogVersion
}

func (p GraphRemote) Input(ctx context.Context, g partition.Group, tenant string, generation int64, input partition.Input) ([]byte, error) {
	var result struct {
		Data []byte `json:"data"`
	}
	err := p.Client.JSON(ctx, graphShard(g), http.MethodPost, "/cluster/graph/input", partition.Action{Tenant: tenant, Generation: generation, Inputs: []partition.Input{input}}, &result)
	return result.Data, graphRemoteError(err)
}
func (p GraphRemote) Read(ctx context.Context, g partition.Group, r partition.ReadRequest) (partition.ReadResult, error) {
	var result partition.ReadResult
	err := p.Client.JSON(ctx, graphShard(g), http.MethodPost, "/cluster/graph/read", r, &result)
	return result, graphRemoteError(err)
}
func (p GraphRemote) ReadBatch(ctx context.Context, g partition.Group, requests []partition.ReadRequest) ([]partition.ReadResult, error) {
	var result []partition.ReadResult
	err := p.Client.JSON(ctx, graphShard(g), http.MethodPost, "/cluster/graph/read-batch", requests, &result)

	return result, graphRemoteError(err)
}

func (p GraphRemote) Action(ctx context.Context, g partition.Group, a partition.Action, result any) error {
	return graphRemoteError(p.Client.JSON(ctx, graphShard(g), http.MethodPost, "/cluster/graph/action", a, result))
}

func (p GraphRemote) FragmentBatch(ctx context.Context, g partition.Group, actions []partition.Action) ([]json.RawMessage, error) {
	body, err := json.Marshal(actions)
	if err != nil {
		return nil, err
	}
	if len(body) <= partition.MaxFragmentBatchBytes {
		var result []json.RawMessage
		err := p.Client.JSON(ctx, graphShard(g), http.MethodPost, "/cluster/graph/fragment-batch", json.RawMessage(body), &result)
		if err == nil {
			return result, nil
		}
		var response *HTTPError
		endpointMissing := errors.As(err, &response) && (response.Status == http.StatusNotImplemented ||
			(response.Status == http.StatusNotFound && response.ErrorCode == "" &&
				(response.Body == "404 page not found\n" || !json.Valid([]byte(response.Body)))))
		if !endpointMissing {
			return nil, graphRemoteError(err)
		}
	}
	// The legacy endpoint is used only before a batch was proposed, or when
	// an otherwise valid set exceeds the bounded batch request size.
	results := make([]json.RawMessage, len(actions))
	workers, workerCtx := errgroup.WithContext(ctx)
	workers.SetLimit(4)
	for i, action := range actions {
		workers.Go(func() error { return p.Action(workerCtx, g, action, &results[i]) })
	}
	return results, workers.Wait()
}
