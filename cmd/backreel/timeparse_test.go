package main

import (
	"testing"
	"time"
)

func TestParseTime(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Skip("no time zone database")
	}
	now := time.Date(2026, 10, 31, 15, 0, 0, 0, paris)
	tests := map[string]time.Time{
		"now":                  now,
		"10s":                  now.Add(-10 * time.Second),
		"-10s":                 now.Add(-10 * time.Second),
		"1h30m":                now.Add(-90 * time.Minute),
		"2026-10-27T14:32:07Z": time.Date(2026, 10, 27, 14, 32, 7, 0, time.UTC),
		"14:32:07":             time.Date(2026, 10, 31, 14, 32, 7, 0, paris),
		"14:32:07.250":         time.Date(2026, 10, 31, 14, 32, 7, 250e6, paris),
		"14:32":                time.Date(2026, 10, 31, 14, 32, 0, 0, paris),
	}
	for in, want := range tests {
		got, err := parseTime(in, now)
		if err != nil || !got.Equal(want) {
			t.Errorf("parseTime(%q) = %s, %v; want %s", in, got, err, want)
		}
	}
	for _, in := range []string{"", "yesterday", "-ten", "10", "25:00"} {
		if _, err := parseTime(in, now); err == nil {
			t.Errorf("parseTime(%q) must fail", in)
		}
	}
}
