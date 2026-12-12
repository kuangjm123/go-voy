// Package ingest implements the control-plane UsageIngest and BillingIngest
// gRPC services backed by LedgerStore.
package ingest

import (
	"context"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane"
	"go-voy/pkg/controlplane/ledger"
	"go-voy/pkg/stats"
)

// Server implements both UsageIngestServer and BillingIngestServer.
type Server struct {
	aigwv1.UnimplementedUsageIngestServer
	aigwv1.UnimplementedBillingIngestServer

	store     ledger.LedgerStore
	authz     *controlplane.NodeAuthorizer
	conflicts *stats.Counter
}

// NewServer creates an ingest gRPC server backed by store.
func NewServer(store ledger.LedgerStore, registry *stats.Registry) *Server {
	return NewServerWithAuthorizer(store, registry, nil)
}

// NewServerWithAuthorizer creates an ingest gRPC server enforcing optional mTLS
// node and team authorization on every incoming batch.
func NewServerWithAuthorizer(store ledger.LedgerStore, registry *stats.Registry, authz *controlplane.NodeAuthorizer) *Server {
	s := &Server{store: store, authz: authz}
	if registry != nil {
		s.conflicts = registry.Scope("billing.").Counter("finalize_conflict_total")
	}
	return s
}

// Report ingests a batch of UsageReports idempotently.
func (s *Server) Report(ctx context.Context, batch *aigwv1.UsageBatch) (*aigwv1.Ack, error) {
	grant, err := s.authz.AuthorizePeer(ctx)
	if err != nil {
		return nil, err
	}
	ack := &aigwv1.Ack{}
	if batch == nil {
		return ack, nil
	}
	for _, rep := range batch.GetReports() {
		if rep == nil || rep.GetEventId() == "" || rep.GetRequestUuid() == "" {
			id := ""
			if rep != nil {
				id = rep.GetEventId()
			}
			ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
				EventId:   id,
				Reason:    "missing event_id or request_uuid",
				Retryable: false,
			})
			continue
		}
		if err := s.authz.AuthorizeRecord(grant, rep.GetNodeId(), rep.GetIdentity().GetTeamId()); err != nil {
			ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
				EventId:   rep.GetEventId(),
				Reason:    "unauthorized_node_or_team",
				Retryable: false,
			})
			continue
		}
		if _, err := s.store.SaveUsageReport(ctx, rep); err != nil {
			ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
				EventId:   rep.GetEventId(),
				Reason:    err.Error(),
				Retryable: true,
			})
			continue
		}
		ack.Accepted++
	}
	return ack, nil
}

// Publish ingests a batch of BillingEvents idempotently.
func (s *Server) Publish(ctx context.Context, batch *aigwv1.BillingBatch) (*aigwv1.Ack, error) {
	grant, err := s.authz.AuthorizePeer(ctx)
	if err != nil {
		return nil, err
	}
	ack := &aigwv1.Ack{}
	if batch == nil {
		return ack, nil
	}
	for _, ev := range batch.GetEvents() {
		if ev == nil || ev.GetEventId() == "" || ev.GetReservationId() == "" || ev.GetEventType() == aigwv1.BillingEventType_BILLING_EVENT_UNSPECIFIED {
			id := ""
			if ev != nil {
				id = ev.GetEventId()
			}
			ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
				EventId:   id,
				Reason:    "missing event_id, reservation_id, or event_type",
				Retryable: false,
			})
			continue
		}
		if err := s.authz.AuthorizeRecord(grant, ev.GetNodeId(), ev.GetIdentity().GetTeamId()); err != nil {
			ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
				EventId:   ev.GetEventId(),
				Reason:    "unauthorized_node_or_team",
				Retryable: false,
			})
			continue
		}
		_, conflict, err := s.store.ApplyBillingEvent(ctx, ev)
		if err != nil {
			ack.Rejected = append(ack.Rejected, &aigwv1.Rejection{
				EventId:   ev.GetEventId(),
				Reason:    err.Error(),
				Retryable: true,
			})
			continue
		}
		if conflict && s.conflicts != nil {
			s.conflicts.Inc()
		}
		ack.Accepted++
	}
	return ack, nil
}
