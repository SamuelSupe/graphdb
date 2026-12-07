package partition

import (
	"context"
	"encoding/json"
	"fmt"
)

type metadataEnvelope struct {
	Digest string          `json:"digest"`
	Data   json.RawMessage `json:"data"`
}

func (s Store) journalObjects(ctx context.Context, keys ...string) error {
	if files, ok := s.Objects.(interface {
		JournalReplicatedObjects(context.Context, []string) error
	}); ok && len(keys) > 1 {
		return files.JournalReplicatedObjects(ctx, keys)
	}
	return nil
}

func (s Store) load(ctx context.Context, key string, value any) error {
	_, _, err := s.loadRaw(ctx, key, value)
	return err
}

func (s Store) loadRaw(ctx context.Context, key string, value any) ([]byte, string, error) {
	data, err := s.Objects.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	var envelope metadataEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, "", fmt.Errorf("%w: malformed graph metadata in %q: %v", ErrPartitionCorrupt, key, err)
	}
	if !validDigest(envelope.Digest) || sha256Hex(envelope.Data) != envelope.Digest {
		return nil, "", fmt.Errorf("%w: graph metadata checksum mismatch in %q", ErrPartitionCorrupt, key)
	}
	if err := json.Unmarshal(envelope.Data, value); err != nil {
		return nil, "", fmt.Errorf("%w: malformed graph record in %q: %v", ErrPartitionCorrupt, key, err)
	}
	return envelope.Data, envelope.Digest, nil
}

func (s Store) save(ctx context.Context, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(metadataEnvelope{Digest: sha256Hex(data), Data: data})
	if err != nil {
		return err
	}
	return s.Objects.Put(ctx, key, encoded)
}
