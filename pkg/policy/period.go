package policy

import (
	"fmt"
	"time"
	_ "time/tzdata"

	"go-voy/pkg/aigw"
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

// QuotaPeriodWindow computes the period key and Redis expiration TTL for the
// reservation creation timestamp `now` in the policy's IANA timezone.
func QuotaPeriodWindow(period aigw.QuotaPeriod, timezone string, now time.Time) (periodKey string, ttl time.Duration, err error) {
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
