package main

import (
	"fmt"
	"proxyblob/internal/operator"
	"slices"
	"time"

	"github.com/jedib0t/go-pretty/table"
)

// RenderListenerTable formats listeners in configuration order. The short
// form shows name, status and protocol; long adds the storage URL and start
// time, which tell apart listeners sharing an account.
func RenderListenerTable(listeners []operator.ListenerInfo, defaultID string, long bool) string {
	t := table.NewWriter()
	t.SetStyle(table.StyleRounded)
	if long {
		t.AppendHeader(table.Row{"Name", "Status", "Protocol", "Address", "Started At"})
	} else {
		t.AppendHeader(table.Row{"Name", "Status", "Protocol"})
	}

	// ANSI color codes
	const (
		colorReset = "\033[0m"
		colorRed   = "\033[31m"
		colorGreen = "\033[32m"
	)

	for _, l := range listeners {
		name := l.ID
		if l.ID == defaultID {
			name += " (default)"
		}
		// Color the status: green for running, red for stopped
		statusColor := colorReset
		switch l.Status {
		case "running":
			statusColor = colorGreen
		case "stopped":
			statusColor = colorRed
		}
		status := l.Status
		if colorOutput {
			status = statusColor + l.Status + colorReset
		}
		if !long {
			t.AppendRow(table.Row{name, status, l.Protocol})
			continue
		}
		startedAt := ""
		if l.Status == "running" && !l.StartedAt.IsZero() {
			startedAt = l.StartedAt.Format("2006-01-02 15:04:05")
		}
		t.AppendRow(table.Row{name, status, l.Protocol, l.Address, startedAt})
	}

	return t.Render()
}

// RenderAgentTable formats agents at now, oldest connection first. The short
// form fits a normal terminal; long adds every column and the full IDs.
// Session expiry is informational: it neither guarantees liveness nor
// schedules disconnection.
func RenderAgentTable(agents []operator.AgentInfo, now time.Time, long bool) string {
	agents = slices.Clone(agents)
	slices.SortStableFunc(agents, func(a, b operator.AgentInfo) int { return a.CreatedAt.Compare(b.CreatedAt) })

	t := table.NewWriter()
	t.SetStyle(table.StyleRounded)
	if long {
		t.AppendHeader(table.Row{"Agent ID", "Info", "Listener", "Proxy Port", "Connected At", "Last Seen", "Session Expires"})
	} else {
		t.AppendHeader(table.Row{"Agent ID", "Info", "Listener", "Proxy Port", "Last Seen"})
	}
	for _, a := range agents {
		lastSeen := formatRelativeTime(a.LastSeenTime(), now)
		if long {
			t.AppendRow(table.Row{
				a.ID, a.Info, a.ListenerID, a.ProxyPort,
				a.CreatedAt.Format("2006-01-02 15:04:05"),
				lastSeen, formatSessionExpiry(a.SessionExpiry, now),
			})
		} else {
			t.AppendRow(table.Row{shortID(a.ID), a.Info, a.ListenerID, a.ProxyPort, lastSeen})
		}
	}
	return t.Render()
}

// formatSessionExpiry shows when the session expires and how long remains, in
// one column: "2026-11-16 13:49:10 UTC (23h59m40s)". The zero time is unknown
// (aznet did not report it) and is never estimated.
func formatSessionExpiry(expiry, now time.Time) string {
	if expiry.IsZero() {
		return "unknown"
	}
	remaining := expiry.Sub(now)
	var left string
	switch {
	case remaining <= 0:
		left = "expired"
	case remaining < time.Second:
		left = "<1s"
	default:
		left = remaining.Truncate(time.Second).String()
	}
	return expiry.UTC().Format("2006-01-02 15:04:05 UTC") + " (" + left + ")"
}

// formatRelativeTime returns a human-readable relative time string at now.
// An unknown (zero) timestamp is reported as unknown rather than as an age.
func formatRelativeTime(t, now time.Time) string {
	if t.IsZero() {
		return "unknown"
	}
	d := max(now.Sub(t), 0)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}
