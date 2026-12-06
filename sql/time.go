package sql

import (
	"fmt"
	"time"
)

// SQL timestamps represent instants in UTC, retaining nanosecond precision.
// Zone-less SQL literals use UTC; DATE truncates to the UTC calendar day.
func normalizeTime(value any, date bool) (time.Time, error) {
	var t time.Time
	switch v := value.(type) {
	case time.Time:
		t = v.Round(0).UTC()
	case string:
		var err error
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02"} {
			t, err = time.Parse(layout, v)
			if err == nil {
				break
			}
		}
		if err != nil {
			return time.Time{}, fmt.Errorf("%w: invalid timestamp %q", ErrConstraint, v)
		}
		t = t.UTC()
	default:
		return time.Time{}, fmt.Errorf("%w: expected time.Time or timestamp string, got %T", ErrConstraint, value)
	}
	if t.Year() < 1 || t.Year() > 9999 {
		return time.Time{}, fmt.Errorf("%w: timestamp year outside 1..9999", ErrConstraint)
	}
	if date {
		t = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	}
	return t, nil
}
