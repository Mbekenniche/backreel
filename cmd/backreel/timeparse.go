package main

import (
	"fmt"
	"strings"
	"time"
)

// parseTime reads an instant written as RFC 3339 (2026-10-27T14:32:07Z), as a clock
// time today in local time (14:32:07), or as a duration before now (10s, 1h30m).
func parseTime(s string, now time.Time) (time.Time, error) {
	if s == "now" {
		return now, nil
	}
	// A leading minus, as in -10s, means the same as 10s.
	if d, err := time.ParseDuration(strings.TrimPrefix(s, "-")); err == nil && d >= 0 {
		return now.Add(-d), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	for _, layout := range []string{"15:04:05", "15:04"} {
		if c, err := time.ParseInLocation(layout, s, now.Location()); err == nil {
			y, m, d := now.Date()
			return time.Date(y, m, d, c.Hour(), c.Minute(), c.Second(), c.Nanosecond(), now.Location()), nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot read %q as a time: use 2026-10-27T14:32:07Z, 14:32:07 or 10s", s)
}
