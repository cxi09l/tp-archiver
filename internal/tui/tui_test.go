package tui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"

	"github.com/tupora/tp-archiver/internal/core"
)

func TestDashboard(t *testing.T) {
	start := time.Now()
	rows := rowsMsg{
		{Job: "orders", Mode: "archive", State: core.State{Status: core.StatusFailed, RunRows: 500,
			StartedAt: start, UpdatedAt: start.Add(10 * time.Second), LastError: "disk full"}},
		{Job: "events", Mode: "copy", Err: core.ErrNotFound},
	}
	var m tea.Model = model{every: time.Second}
	if !strings.Contains(m.View(), "Loading") {
		t.Fatal("expected a loading message before the first load")
	}
	m, _ = m.Update(rows)
	view := m.View()
	for _, want := range []string{"orders", "failed", "50", "disk full", "events", "never run"} {
		if !strings.Contains(view, want) {
			t.Errorf("view is missing %q:\n%s", want, view)
		}
	}
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyDown})
	if !strings.Contains(m.View(), "has not run yet") {
		t.Errorf("details did not follow the cursor:\n%s", m.View())
	}
	if _, cmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")}); cmd == nil {
		t.Error("q did not quit")
	}
}
