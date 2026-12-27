package aigw

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	aigwv1 "go-voy/api/aigw/v1"
)

var fallbackUUIDSeq atomic.Uint64

// NewUUIDv4 generates a globally unique UUIDv4 string without external deps.
func NewUUIDv4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[0:8], uint64(time.Now().UnixNano()))
		binary.BigEndian.PutUint64(b[8:16], fallbackUUIDSeq.Add(1))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// UsageReportInput holds the immutable facts needed to construct a UsageReport.
type UsageReportInput struct {
	EventID          string
	RequestUUID      string
	RequestID        string
	NodeID           string
	OccurredAt       time.Time
	Duration         time.Duration
	TTFB             time.Duration
	TTFT             time.Duration
	TPOT             time.Duration
	Identity         *RequestIdentity
	RequestedModel   string
	UpstreamModel    string
	APIPath          string
	ResponseCode     int
	FailureReason    string
	Usage            Usage
	ConfigGeneration uint64
	Attempts         []AttemptRecord
	Streamed         bool
	RouteTraceJSON   string
	UserPrompt       string
}

// BuildUsageReport constructs an immutable, redacted *aigwv1.UsageReport.
func BuildUsageReport(in UsageReportInput) *aigwv1.UsageReport {
	if in.EventID == "" {
		in.EventID = NewUUIDv4()
	}
	if in.OccurredAt.IsZero() {
		in.OccurredAt = time.Now().UTC()
	}

	var id *aigwv1.RequestIdentity
	if in.Identity != nil {
		id = &aigwv1.RequestIdentity{
			TeamId:       in.Identity.TeamID,
			MemberId:     in.Identity.MemberID,
			VirtualKeyId: in.Identity.VirtualKeyID,
		}
	}

	return &aigwv1.UsageReport{
		EventId:             in.EventID,
		RequestUuid:         in.RequestUUID,
		RequestId:           in.RequestID,
		NodeId:              in.NodeID,
		OccurredAt:          timestamppb.New(in.OccurredAt),
		Duration:            durationpb.New(in.Duration),
		Ttfb:                durationpb.New(in.TTFB),
		Identity:            id,
		RequestedModel:      truncateModel(in.RequestedModel),
		UpstreamModel:       truncateModel(in.UpstreamModel),
		ApiPath:             stripQuery(in.APIPath),
		ResponseCode:        uint32(in.ResponseCode),
		FailureReason:       in.FailureReason,
		TokenUsageSource:    toProtoUsageSource(in.Usage.Source),
		PromptTokens:        uint64(maxInt64(in.Usage.PromptTokens, 0)),
		CompletionTokens:    uint64(maxInt64(in.Usage.CompletionTokens, 0)),
		TotalTokens:         uint64(maxInt64(in.Usage.TotalTokens, 0)),
		CachedInputTokens:   uint64(maxInt64(in.Usage.CachedInputTokens, 0)),
		CacheCreationTokens: uint64(maxInt64(in.Usage.CacheCreationTokens, 0)),
		ReasoningTokens:     uint64(maxInt64(in.Usage.ReasoningTokens, 0)),
		Ttft:                durationpb.New(in.TTFT),
		Tpot:                durationpb.New(in.TPOT),
		ConfigGeneration:    fmt.Sprintf("%d", in.ConfigGeneration),
		PricingVersion:      in.Usage.PricingVersion,
		Attempts:            buildAttemptReports(in.Attempts),
		Streamed:            in.Streamed,
		RouteTraceJson:      in.RouteTraceJSON,
		UserPrompt:          TruncateUserPrompt(in.UserPrompt),
	}
}

// BillingEventInput holds the immutable facts needed to construct a BillingEvent.
type BillingEventInput struct {
	EventID               string
	RequestUUID           string
	RequestID             string
	ReservationID         string
	IdempotencyKey        string
	OccurredAt            time.Time
	Identity              *RequestIdentity
	EventType             aigwv1.BillingEventType
	Currency              string
	EstimatedAmountMicros *int64
	ActualAmountMicros    *int64
	Usage                 Usage
	UpstreamModel         string
	Attempts              []AttemptRecord
	Reason                string
	ConfigGeneration      uint64
	NodeID                string
}

// BuildBillingEvent constructs an immutable, redacted *aigwv1.BillingEvent.
func BuildBillingEvent(in BillingEventInput) *aigwv1.BillingEvent {
	if in.EventID == "" {
		in.EventID = NewUUIDv4()
	}
	if in.OccurredAt.IsZero() {
		in.OccurredAt = time.Now().UTC()
	}
	var id *aigwv1.RequestIdentity
	if in.Identity != nil {
		id = &aigwv1.RequestIdentity{
			TeamId:       in.Identity.TeamID,
			MemberId:     in.Identity.MemberID,
			VirtualKeyId: in.Identity.VirtualKeyID,
		}
	}
	ev := &aigwv1.BillingEvent{
		EventId:             in.EventID,
		RequestUuid:         in.RequestUUID,
		RequestId:           in.RequestID,
		ReservationId:       in.ReservationID,
		IdempotencyKey:      in.IdempotencyKey,
		OccurredAt:          timestamppb.New(in.OccurredAt),
		Identity:            id,
		EventType:           in.EventType,
		Currency:            in.Currency,
		PromptTokens:        uint64(maxInt64(in.Usage.PromptTokens, 0)),
		CompletionTokens:    uint64(maxInt64(in.Usage.CompletionTokens, 0)),
		TotalTokens:         uint64(maxInt64(in.Usage.TotalTokens, 0)),
		CachedInputTokens:   uint64(maxInt64(in.Usage.CachedInputTokens, 0)),
		CacheCreationTokens: uint64(maxInt64(in.Usage.CacheCreationTokens, 0)),
		ReasoningTokens:     uint64(maxInt64(in.Usage.ReasoningTokens, 0)),
		TokenUsageSource:    toProtoUsageSource(in.Usage.Source),
		PricingVersion:      in.Usage.PricingVersion,
		UpstreamModel:       truncateModel(in.UpstreamModel),
		Attempts:            buildAttemptReports(in.Attempts),
		Reason:              in.Reason,
		ConfigGeneration:    fmt.Sprintf("%d", in.ConfigGeneration),
		NodeId:              in.NodeID,
	}
	if in.EstimatedAmountMicros != nil {
		v := *in.EstimatedAmountMicros
		ev.EstimatedAmountMicros = &v
	}
	if in.ActualAmountMicros != nil {
		v := *in.ActualAmountMicros
		ev.ActualAmountMicros = &v
	}
	return ev
}

func buildAttemptReports(attempts []AttemptRecord) []*aigwv1.AttemptReport {
	if len(attempts) == 0 {
		return nil
	}
	out := make([]*aigwv1.AttemptReport, 0, len(attempts))
	for _, a := range attempts {
		out = append(out, &aigwv1.AttemptReport{
			Provider:     a.Provider,
			Cluster:      a.Cluster,
			Target:       fmt.Sprintf("%s/target/%s", a.Pool, a.Target),
			CredentialId: a.CredentialID,
			StatusCode:   uint32(a.StatusCode),
			Latency:      durationpb.New(a.Latency),
			Error:        a.Error,
			Billable:     a.Billable,
		})
	}
	return out
}

func toProtoUsageSource(src TokenUsageSource) aigwv1.TokenUsageSource {
	switch src {
	case TokenUsageUpstream:
		return aigwv1.TokenUsageSource_TOKEN_USAGE_UPSTREAM
	case TokenUsageEstimated:
		return aigwv1.TokenUsageSource_TOKEN_USAGE_ESTIMATED
	case TokenUsageUnknown:
		return aigwv1.TokenUsageSource_TOKEN_USAGE_UNKNOWN
	default:
		return aigwv1.TokenUsageSource_TOKEN_USAGE_SOURCE_UNSPECIFIED
	}
}

func stripQuery(path string) string {
	if i := strings.IndexByte(path, '?'); i >= 0 {
		return path[:i]
	}
	return path
}

func truncateModel(m string) string {
	if len(m) > maxModelLength {
		return m[:maxModelLength]
	}
	return m
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
