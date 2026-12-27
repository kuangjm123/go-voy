package ads

import (
	"time"

	"go-voy/pkg/xds"
)

// SubStateSnapshot is the admin-facing view of the Delta Resource subscription.
type SubStateSnapshot struct {
	TypeURL            xds.TypeURL `json:"type_url"`
	SystemVersion      string      `json:"system_version"`
	LatestNonce        string      `json:"latest_nonce"`
	KnownResourceCount int         `json:"known_resource_count"`
	LastNACK           string      `json:"last_nack,omitempty"`
	FirstACK           bool        `json:"first_ack"`
	AppliedAt          time.Time   `json:"applied_at,omitempty"`
}
