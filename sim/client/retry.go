package client

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// retryable reports errors where the same request_id can be submitted again.
// AlreadyExists means the previous Infer is still running, so the ID is reused
// after a backoff rather than minted anew.
func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.AlreadyExists, codes.Aborted:
		return true
	default:
		return false
	}
}
