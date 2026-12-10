// Package streaminfo carries per stream state shared by the HTTP connection
// manager, HTTP filters, the router and access loggers.
package streaminfo

import "time"

// StreamInfo is the mutable record for one downstream request/response pair.
// It is written by the filter chain and read after the stream completes, so no
// locking is required in the current single goroutine per connection model.
type StreamInfo struct {
	StartTime time.Time

	RequestID string
	Protocol  string
	Method    string
	Path      string
	Host      string

	DownstreamRemote string
	DownstreamLocal  string

	RouteName   string
	VirtualHost string

	UpstreamCluster string
	UpstreamHost    string
	UpstreamAddress string

	ResponseCode int
	Attempts     int

	BytesReceived int64
	BytesSent     int64

	UpstreamConnectTime time.Duration
	Duration            time.Duration
	FailureReason       string
}

// New returns a StreamInfo with the start time set.
func New() *StreamInfo {
	return &StreamInfo{StartTime: time.Now()}
}

// Finish records total duration. It is safe to call more than once.
func (s *StreamInfo) Finish() {
	if !s.StartTime.IsZero() {
		s.Duration = time.Since(s.StartTime)
	}
}
