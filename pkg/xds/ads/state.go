package ads

import "time"

// subState is the per-type (version, nonce) state machine of
// docs/M1_ADS_CLIENT_PLAN.md §4. All fields are owned by the single Run
// loop goroutine: no locking is required, and adding cross-goroutine
// access here would break the single-sender discipline.
type subState struct {
	spec Subscription

	// ackVersion is the version of the last successfully applied response.
	// It is what a NACK reports (rule 2: never the rejected version) and
	// what a reconnect resends (rule 3: versions survive, nonces do not).
	ackVersion string

	// latestNonce is the nonce of the most recent response for this type.
	// It is cleared on reconnect: a nonce is only meaningful on the stream
	// it arrived on.
	latestNonce string

	// firstACK is set once the first response has been applied and ACKed.
	// It gates Ready() (wired in a later M1 stage).
	firstACK bool

	// warming is set when a response was received but its cross-type
	// dependencies are not ready yet. The coordinator (later stage) drives
	// it; the client only carries it for status reporting.
	warming bool

	// lastNACK is the reason of the most recent NACK, for admin output
	// only. Error messages stay local: no secrets ride this value.
	lastNACK string

	appliedAt time.Time
}
