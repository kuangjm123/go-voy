package aigw

import (
	"net/http"
	"time"

	"go-voy/pkg/aigw/codec"
	"go-voy/pkg/routegroup"
	rgruntime "go-voy/pkg/routegroup/runtime"
)

// RequestContextKey is the fixed StreamContext.Metadata key holding *RequestContext.
const RequestContextKey = "go_voy.aigw.request_context"

// AttemptRecord records the outcome of one upstream attempt without ever storing
// raw credential material.
type AttemptRecord struct {
	Attempt      int
	Provider     string
	Cluster      string
	Pool         string
	Target       string
	CredentialID string // SDS secret name, never the secret bytes
	StatusCode   int
	Latency      time.Duration
	Error        string
	Billable     bool
}

// AttemptCandidate is one pre-planned upstream target for a downstream request.
type AttemptCandidate struct {
	Pool              string
	Target            string
	Cluster           string
	Provider          string
	BaseURL           string
	APIStyle          string
	CredentialSecret  string
	UpstreamModel     string
	SupportsStreaming bool
	Supply            TargetSupplyLimits
}

// RouteGroupContext attaches L3 RouteGroup orchestration state to a RequestContext.
type RouteGroupContext struct {
	Engine            *rgruntime.Engine
	Group             *routegroup.Group
	AllGroups         map[string]*routegroup.Group
	Sources           []rgruntime.CandidateSource
	PlanReq           rgruntime.PlanRequest
	Outcome           rgruntime.PlanOutcome
	Trace             routegroup.RouteTrace
	SessionKey        string
	TurnID            string
	PoolName          string
	ToolResultCount   int
	StepCount         int
	TranscriptText    string
	SelectedCandidate *rgruntime.PlannedCandidate
	StreamScanner     *rgruntime.FirstTokenScanner
}

// RequestContext carries strongly-typed AI Gateway state for a single request.
type RequestContext struct {
	Snapshot             *RuntimeSnapshot
	Identity             *RequestIdentity
	VirtualKey           *VirtualKey
	RequestUUID          string
	RequestID            string
	NodeID               string
	APIPath              string
	StartedAt            time.Time
	TTFB                 time.Duration
	RouteName            string
	RequestedModel       string
	PrefixHash           uint64
	DownstreamProtocol   codec.Protocol
	UpstreamProtocol     codec.Protocol
	StreamRequested      bool
	Streamed             bool
	StreamAborted        bool
	ClientCanceled       bool
	FirstTokenAt         time.Time
	LastTokenAt          time.Time
	PrimaryPool          string
	FallbackPolicy       *FallbackPolicy
	Plan                 []AttemptCandidate
	AllowRetryPost       bool
	IdempotencyKey       string
	ReservationID        string
	ReservedAmountMicros int64
	ReservedCurrency     string
	EstimatedTokens      int64
	Usage                Usage
	SoftLimitBreached    bool
	FinalizeState        string
	ConfigGeneration     uint64
	FallbackReason       string
	Attempts             []AttemptRecord
	RouteGroup           *RouteGroupContext
	RouteTraceJSON       string

	// Executor is invoked by the router when present in Metadata.
	Executor AttemptExecutor
}

// AttemptExecutor executes an AI Attempt Plan inside the router.
type AttemptExecutor interface {
	BuildRequest(candidate AttemptCandidate, attempt int, idempotencyKey string, hostAuthority string) (*http.Request, error)
	ShouldCooldown(candidate AttemptCandidate, statusCode int) (bool, time.Duration, CooldownScope)
	RecordCooldown(candidate AttemptCandidate, upstreamModel string, scope CooldownScope, d time.Duration)
	RecordAttemptResult(provider string, statusCode int, err error)
	RecordFallback(fromProvider, toProvider, reason string)
}

// SupplyAwareExecutor is an optional extension of AttemptExecutor that enforces
// supply-side per-attempt AIMD concurrency, static RPM/TPM fallback, and team
// share fairness. When a target is supply-limited, the router skips it and
// fails over to the next Target; when all Targets are exhausted, returns 503 + Retry-After.
type SupplyAwareExecutor interface {
	AcquireSupplyAttempt(candidate AttemptCandidate) (release func(statusCode int, actualTokens int64, latency time.Duration, err error), ok bool, reason string)
}
