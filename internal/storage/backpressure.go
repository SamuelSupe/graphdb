package storage

import "errors"

const backpressureReasonCommitTailTooLong = "commit_tail_too_long"

func findBackpressureReason(err error, code string) (BackpressureReason, bool) {
	var pressure *BackpressureError
	if !errors.As(err, &pressure) {
		return BackpressureReason{}, false
	}
	for _, reason := range pressure.Reasons {
		if reason.Code == code {
			return reason, true
		}
	}
	return BackpressureReason{}, false
}
