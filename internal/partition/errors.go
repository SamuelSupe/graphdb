package partition

import (
	"fmt"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

// ErrFragmentChangeBudget marks fragment mutation count/byte budget violations.
var ErrFragmentChangeBudget = fmt.Errorf("%w: fragment change budget exceeded", storage.ErrInvalidArgument)

// ProtocolFeatureError reports that a cluster control or graph operation requires
// a higher Raft protocol version than the target group currently runs.
type ProtocolFeatureError struct {
	Feature          string
	RequiredProtocol int
	Message          string
	Err              error
}

func (e *ProtocolFeatureError) Error() string {
	if e.Message != "" {
		if e.Err != nil {
			return fmt.Sprintf("%s: %s", e.Err.Error(), e.Message)
		}
		return e.Message
	}
	if e.Err != nil {
		return fmt.Sprintf("%s: %s requires protocol %d", e.Err.Error(), e.Feature, e.RequiredProtocol)
	}
	return fmt.Sprintf("%s requires protocol %d", e.Feature, e.RequiredProtocol)
}

func (e *ProtocolFeatureError) Unwrap() error {
	return e.Err
}
