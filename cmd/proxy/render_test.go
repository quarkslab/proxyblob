package main

import (
	"proxyblob/internal/operator"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestFormatSessionExpiry(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	expiry := now.Add(time.Hour)
	for _, tc := range []struct {
		expiry, at time.Time
		want       string
	}{
		{expiry, now, "2026-10-05 13:00:00 UTC (1h0m0s)"},
		{expiry, now.Add(30 * time.Minute), "2026-10-05 13:00:00 UTC (30m0s)"},
		{expiry, now.Add(time.Hour - time.Millisecond), "2026-10-05 13:00:00 UTC (<1s)"}, // never rounded to expired
		{expiry, now.Add(time.Hour), "2026-10-05 13:00:00 UTC (expired)"},                // exact boundary
		{now.Add(-time.Second), now, "2026-10-05 11:59:59 UTC (expired)"},
		{time.Time{}, now, "unknown"}, // aznet did not report it: never inferred
		{expiry.In(time.FixedZone("CET", 3600)), now, "2026-10-05 13:00:00 UTC (1h0m0s)"},
	} {
		if got := formatSessionExpiry(tc.expiry, tc.at); got != tc.want {
			t.Errorf("formatSessionExpiry(%v, %v) = %q, want %q", tc.expiry, tc.at, got, tc.want)
		}
	}
}

func testAgent(id, info string, created time.Time) operator.AgentInfo {
	c := &operator.AgentConnection{ID: id, Info: info, ListenerID: "blob", CreatedAt: created}
	c.LastSeen.Store(created.UnixNano())
	return operator.AgentInfo{AgentConnection: c, ProxyPort: "1080", SessionExpiry: created.Add(24 * time.Hour)}
}

func TestRenderAgentTableShortAndLong(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	older := testAgent("aaaaaaaa-1111-4111-8111-111111111111", "old@host", now.Add(-time.Hour))
	newer := testAgent("bbbbbbbb-2222-4222-8222-222222222222", "new@host", now.Add(-time.Minute))
	agents := []operator.AgentInfo{newer, older}

	short := RenderAgentTable(agents, now, false)
	for _, want := range []string{"ID", "INFO", "LISTENER", "PORT", "LAST SEEN", "aaaaaaaa", "old@host", "blob", "1080"} {
		if !strings.Contains(short, want) {
			t.Errorf("short table missing %q:\n%s", want, short)
		}
	}
	for _, absent := range []string{older.ID, "CONNECTED AT", "SESSION EXPIRES"} {
		if strings.Contains(short, absent) {
			t.Errorf("short table contains %q:\n%s", absent, short)
		}
	}
	if strings.Index(short, "aaaaaaaa") > strings.Index(short, "bbbbbbbb") {
		t.Errorf("rows not ordered by connection time:\n%s", short)
	}

	long := RenderAgentTable(agents, now, true)
	for _, want := range []string{older.ID, "CONNECTED AT", "SESSION EXPIRES", "2026-10-06 11:00:00 UTC (23h0m0s)"} {
		if !strings.Contains(long, want) {
			t.Errorf("long table missing %q:\n%s", want, long)
		}
	}
	if strings.Contains(long, "AUTHORIZATION REMAINING") {
		t.Errorf("long table still has the duplicate expiry column:\n%s", long)
	}
	if agents[0].ID != newer.ID {
		t.Error("rendering reordered the caller's slice")
	}
}

// Relative times must use the same now as the expiry column, and an agent
// without a last-seen timestamp must not show a negative age.
func TestRenderAgentTableUsesNow(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	seen := testAgent("aaaaaaaa-1111-4111-8111-111111111111", "seen@host", now.Add(-2*time.Hour))
	unknown := testAgent("bbbbbbbb-2222-4222-8222-222222222222", "unknown@host", now.Add(-time.Minute))
	unknown.LastSeen.Store(0)
	table := RenderAgentTable([]operator.AgentInfo{unknown, seen}, now, false)
	if !strings.Contains(table, "2h ago") {
		t.Errorf("table did not use now for last seen:\n%s", table)
	}
	if !strings.Contains(table, "unknown") {
		t.Errorf("table did not mark zero last seen as unknown:\n%s", table)
	}
}

func TestFormatRelativeTimeUsesNow(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		at   time.Time
		want string
	}{
		{time.Time{}, "unknown"},
		{now.Add(-2 * time.Hour), "2h ago"},
		{now.Add(5 * time.Second), "0s ago"},
	} {
		if got := formatRelativeTime(tc.at, now); got != tc.want {
			t.Errorf("formatRelativeTime(%v, %v) = %q, want %q", tc.at, now, got, tc.want)
		}
	}
}

func TestMatchPrefix(t *testing.T) {
	ids := []string{"7535e4a9-aaaa", "7535ffff-bbbb", "25bdf9de-cccc"}
	for _, tc := range []struct {
		prefix string
		want   int
	}{
		{"7535e4a9", 1}, {"25", 1}, {"7535", 2}, {"zz", 0}, {"7535e4a9-aaaa", 1},
	} {
		if got := matchPrefix(ids, tc.prefix); len(got) != tc.want {
			t.Errorf("matchPrefix(%q) = %v, want %d matches", tc.prefix, got, tc.want)
		}
	}
}

func TestRenderListenerTableShortAndLong(t *testing.T) {
	started := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	listeners := []operator.ListenerInfo{
		{ID: "blob", Status: "running", Protocol: "azblob", Address: "https://acct.blob.core.windows.net", StartedAt: started},
		{ID: "queue", Status: "stopped", Protocol: "azqueue", Address: "https://acct.queue.core.windows.net"},
	}
	short := RenderListenerTable(listeners, "blob", false)
	for _, want := range []string{"blob (default)", "queue", "azblob", "running"} {
		if !strings.Contains(short, want) {
			t.Errorf("short table missing %q:\n%s", want, short)
		}
	}
	for _, absent := range []string{"ADDRESS", "STARTED AT", "windows.net"} {
		if strings.Contains(short, absent) {
			t.Errorf("short table contains %q:\n%s", absent, short)
		}
	}
	long := RenderListenerTable(listeners, "blob", true)
	for _, want := range []string{"ADDRESS", "STARTED AT", "https://acct.blob.core.windows.net", "https://acct.queue.core.windows.net", "2026-10-05 12:00:00"} {
		if !strings.Contains(long, want) {
			t.Errorf("long table missing %q:\n%s", want, long)
		}
	}
}

func TestRenderListenerTableNoColor(t *testing.T) {
	listeners := []operator.ListenerInfo{{ID: "blob", Status: "running", Protocol: "azblob"}}
	old := colorOutput
	defer func() { colorOutput = old }()
	colorOutput = true
	if !strings.Contains(RenderListenerTable(listeners, "", false), "\033[") {
		t.Fatal("colored table has no ANSI codes")
	}
	colorOutput = false
	if strings.Contains(RenderListenerTable(listeners, "", false), "\033[") {
		t.Fatal("ANSI codes with colors disabled")
	}
}

func TestWithPrefix(t *testing.T) {
	names := []string{"proxyblobdev", "myproxyblob", "aznetdev-blob", "proxy"}
	tests := []struct {
		prefix string
		want   []string
	}{
		{"", names},
		{"pro", []string{"proxyblobdev", "proxy"}},
		{"az", []string{"aznetdev-blob"}},
		{"zzz", nil},
	}
	for _, tt := range tests {
		if got := withPrefix(names, tt.prefix); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("withPrefix(%q) = %q, want %q", tt.prefix, got, tt.want)
		}
	}
}
