package policy

import (
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"

	"go-voy/pkg/aigw"
)

// Layer identifies the short Redis key prefix for a policy hierarchy layer.
type Layer string

const (
	LayerTeam   Layer = "t"
	LayerMember Layer = "m"
	LayerKey    Layer = "k"
	LayerRoute  Layer = "r"
)

// MinuteBucket returns the UTC Unix-epoch-aligned 60-second bucket and the
// remaining duration until the next minute boundary.
func MinuteBucket(now time.Time) (bucket int64, retryAfter time.Duration) {
	utc := now.UTC()
	sec := utc.Unix()
	bucket = sec / 60
	rem := 60 - (sec % 60)
	if rem <= 0 {
		rem = 60
	}
	return bucket, time.Duration(rem) * time.Second
}

// SanitizeTZ normalizes an IANA timezone name for Redis key segments (e.g. "Asia/Shanghai" -> "Asia_Shanghai").
func SanitizeTZ(tz string) string {
	tz = strings.TrimSpace(tz)
	if tz == "" {
		return "UTC"
	}
	return strings.ReplaceAll(tz, "/", "_")
}

// QuotaUnitSegment returns "micros" or "tokens".
func QuotaUnitSegment(unit aigw.QuotaUnit) string {
	if unit == aigw.UnitMicros {
		return "micros"
	}
	return "tokens"
}

// QuotaCurrencySegment returns the currency code for micros or "NONE" for tokens.
func QuotaCurrencySegment(unit aigw.QuotaUnit, currency string) string {
	if unit == aigw.UnitMicros {
		c := strings.ToUpper(strings.TrimSpace(currency))
		if c == "" {
			return aigw.DefaultBaseCurrency
		}
		return c
	}
	return "NONE"
}

// QuotaPeriodSegment returns "daily", "monthly", or "lifetime".
func QuotaPeriodSegment(period aigw.QuotaPeriod) string {
	switch period {
	case aigw.PeriodMonthly:
		return "monthly"
	case aigw.PeriodLifetime:
		return "lifetime"
	default:
		return "daily"
	}
}

// BucketTag builds the Redis Cluster hash tag "{<layer>:<subject>[|m:<mb>]}".
func BucketTag(layer Layer, subject, modelBucket string) string {
	if modelBucket != "" {
		return fmt.Sprintf("{%s:%s|m:%s}", layer, subject, modelBucket)
	}
	return fmt.Sprintf("{%s:%s}", layer, subject)
}

// GCRABucketKey builds "aigw:tb:{<layer>:<subject>[|m:<mb>]}:<policyName>".
func GCRABucketKey(layer Layer, subject, modelBucket, policyName string) string {
	return fmt.Sprintf("aigw:tb:%s:%s", BucketTag(layer, subject, modelBucket), policyName)
}

// ConcurrencyBucketKey builds "aigw:conc:{<layer>:<subject>[|m:<mb>]}" (no policyName).
func ConcurrencyBucketKey(layer Layer, subject, modelBucket string) string {
	return fmt.Sprintf("aigw:conc:%s", BucketTag(layer, subject, modelBucket))
}

// TPMBucketKey builds "aigw:tpm:{<layer>:<subject>[|m:<mb>]}:<bucket>" (no policyName).
func TPMBucketKey(layer Layer, subject, modelBucket string, minuteBucket int64) string {
	return fmt.Sprintf("aigw:tpm:%s:%d", BucketTag(layer, subject, modelBucket), minuteBucket)
}

// TPMReceiptKey builds "aigw:tpm:res:{<layer>:<subject>[|m:<mb>]}:<resID>".
func TPMReceiptKey(layer Layer, subject, modelBucket, resID string) string {
	return fmt.Sprintf("aigw:tpm:res:%s:%s", BucketTag(layer, subject, modelBucket), resID)
}

// QuotaLedgerKey builds "aigw:quota:{<layer>:<stable_id>}:<unit>:<currency>:<periodType>:<tz>:<periodKey>".
func QuotaLedgerKey(layer Layer, stableID string, unit aigw.QuotaUnit, currency string, period aigw.QuotaPeriod, tz, periodKey string) string {
	return fmt.Sprintf("aigw:quota:{%s:%s}:%s:%s:%s:%s:%s",
		layer,
		stableID,
		QuotaUnitSegment(unit),
		QuotaCurrencySegment(unit, currency),
		QuotaPeriodSegment(period),
		SanitizeTZ(tz),
		periodKey,
	)
}

// QuotaReceiptKey builds "aigw:quota:res:{<layer>:<stable_id>}:<resID>".
func QuotaReceiptKey(layer Layer, stableID, resID string) string {
	return fmt.Sprintf("aigw:quota:res:{%s:%s}:%s", layer, stableID, resID)
}

// QuotaPeriodWindow computes the period key and Redis expiration TTL for the
// reservation creation timestamp `now` in the policy's IANA timezone.
// For PeriodLifetime, periodKey is "lifetime" and ttl is 0 (no expiration).
func QuotaPeriodWindow(period aigw.QuotaPeriod, timezone string, now time.Time) (periodKey string, ttl time.Duration, err error) {
	if period == aigw.PeriodLifetime {
		return "lifetime", 0, nil
	}
	tz := timezone
	if tz == "" {
		tz = "UTC"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return "", 0, fmt.Errorf("invalid timezone %q: %w", tz, err)
	}
	localNow := now.In(loc)

	var nextBoundary time.Time
	switch period {
	case aigw.PeriodDaily:
		periodKey = localNow.Format("2006-01-02")
		nextBoundary = time.Date(localNow.Year(), localNow.Month(), localNow.Day()+1, 0, 0, 0, 0, loc)
	case aigw.PeriodMonthly:
		periodKey = localNow.Format("2006-01")
		nextBoundary = time.Date(localNow.Year(), localNow.Month()+1, 1, 0, 0, 0, 0, loc)
	default:
		return "", 0, fmt.Errorf("unsupported quota period %v", period)
	}

	// Keep key past the period boundary by 7 days for late settlements / audits.
	ttl = nextBoundary.Sub(now) + 7*24*time.Hour
	if ttl < time.Hour {
		ttl = 7 * 24 * time.Hour
	}
	return periodKey, ttl, nil
}
