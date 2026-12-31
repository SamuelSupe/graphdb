package graph

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// SchemaPreset selects which built-in relation types are seeded into a newly
// constructed graph. Default is SchemaPresetCMDBV1 for 2.x backward compatibility.
type SchemaPreset string

const (
	SchemaPresetCMDBV1 SchemaPreset = "cmdb-v1"
	SchemaPresetNone   SchemaPreset = "none"
)

// GraphOptions configures a new Graph instance.
type GraphOptions struct {
	RelationPreset      SchemaPreset
	CustomRelationTypes []RelationType
}

var (
	defaultSchemaPreset atomic.Value
	allowBangOverride   atomic.Bool
)

func init() {
	defaultSchemaPreset.Store(SchemaPresetCMDBV1)
	allowBangOverride.Store(true)
}

// ParseSchemaPreset validates and normalizes a schema preset identifier.
func ParseSchemaPreset(raw string) (SchemaPreset, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(SchemaPresetCMDBV1):
		return SchemaPresetCMDBV1, nil
	case string(SchemaPresetNone):
		return SchemaPresetNone, nil
	default:
		return "", fmt.Errorf("unsupported schema preset %q (want cmdb-v1 or none)", raw)
	}
}

// DefaultSchemaPreset returns the process-wide default relation schema preset.
func DefaultSchemaPreset() SchemaPreset {
	if v, ok := defaultSchemaPreset.Load().(SchemaPreset); ok && v != "" {
		return v
	}
	return SchemaPresetCMDBV1
}

// ConfigureDefaultSchemaPreset sets the default preset used by New().
func ConfigureDefaultSchemaPreset(preset SchemaPreset) error {
	normalized, err := ParseSchemaPreset(string(preset))
	if err != nil {
		return err
	}
	defaultSchemaPreset.Store(normalized)
	return nil
}

// AllowBangOverride returns whether trailing '!' field-name syntax triggers
// FieldMergeReplace override semantics. Enabled by default for 2.x compatibility.
func AllowBangOverride() bool {
	return allowBangOverride.Load()
}

// ConfigureAllowBangOverride toggles trailing '!' field-override syntax parsing.
func ConfigureAllowBangOverride(allow bool) {
	allowBangOverride.Store(allow)
}
