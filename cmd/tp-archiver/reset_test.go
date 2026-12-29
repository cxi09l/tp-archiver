package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// resetConfig writes a config with one job in the given mode whose sink is dir, and returns its path.
func resetConfig(t *testing.T, dir, mode string) string {
	t.Helper()
	path := filepath.Join(dir, "config.yaml")
	cfg := strings.ReplaceAll(`
jobs:
  - name: copied
    mode: MODE
    source: {driver: mysql, dsn_env: TP_TEST_UNSET, table: t, key: id}
    sink: {driver: local, path: "DIR"}
`, "DIR", filepath.ToSlash(filepath.Join(dir, "sink")))
	cfg = strings.ReplaceAll(cfg, "MODE", mode)
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// savedState puts a partly copied job in the sink: it read up to a position and wrote chunk 7.
func savedState(t *testing.T, dir string) core.State {
	t.Helper()
	sink, err := local.New(filepath.Join(dir, "sink"))
	if err != nil {
		t.Fatal(err)
	}
	st := core.State{Job: "copied", Status: core.StatusPartial, Cursor: 42, NextSeq: 7, Rows: 900}
	if err := core.SaveState(context.Background(), sink, st); err != nil {
		t.Fatal(err)
	}
	return st
}

func loadSaved(t *testing.T, dir string) core.State {
	t.Helper()
	sink, err := local.New(filepath.Join(dir, "sink"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := core.LoadState(context.Background(), sink, "copied")
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// The point of the command: the cursor goes, the chunk numbers and the totals stay, so the next
// run reads the table again and cannot overwrite the chunks already archived.
func TestResetClearsTheCursorAndKeepsTheChunkNumbers(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	savedState(t, dir)

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes"}, &out, &out); code != 0 {
		t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
	}
	st := loadSaved(t, dir)
	if st.Cursor != nil {
		t.Errorf("cursor is %v, want null", st.Cursor)
	}
	if st.NextSeq != 7 {
		t.Errorf("next_seq is %d, want 7", st.NextSeq)
	}
	if st.Rows != 900 {
		t.Errorf("rows is %d, want 900", st.Rows)
	}
	if !strings.Contains(out.String(), "chunk 7") {
		t.Errorf("the output does not say what the next run writes:\n%s", out.String())
	}
}

// Only a copy job resumes from its cursor, so any other mode is refused rather than reset.
func TestResetRefusesAJobThatDoesNotCopy(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "archive")
	savedState(t, dir)

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes"}, &out, &out); code != 1 {
		t.Fatalf("exit code %d, want 1:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "only a copy job") {
		t.Errorf("the refusal does not say why:\n%s", out.String())
	}
	if st := loadSaved(t, dir); st.Cursor == nil {
		t.Error("the cursor was cleared for a job that does not copy")
	}
}

// Without -yes nothing changes until the question is answered, and only y or yes answer it.
func TestResetAsksBeforeItClearsTheCursor(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	savedState(t, dir)

	for _, tc := range []struct {
		answer string
		want   bool
	}{
		{"n\n", false},
		{"\n", false},
		{"yes\n", true},
	} {
		t.Run(tc.answer, func(t *testing.T) {
			savedState(t, dir) // each case starts from a job that still has its cursor
			previous := stdin
			stdin = strings.NewReader(tc.answer)
			t.Cleanup(func() { stdin = previous })

			var out bytes.Buffer
			if code := run(context.Background(), []string{"reset", "-config", path}, &out, &out); code != 0 {
				t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
			}
			if !strings.Contains(out.String(), "Reset it?") {
				t.Errorf("the command does not ask:\n%s", out.String())
			}
			cleared := loadSaved(t, dir).Cursor == nil
			if cleared != tc.want {
				t.Errorf("cursor cleared: %v, want %v (answer %q)", cleared, tc.want, tc.answer)
			}
		})
	}
}
