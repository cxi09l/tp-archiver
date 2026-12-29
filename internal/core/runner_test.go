package core_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// memSource is an in-memory table of integer keys.
type memSource struct {
	mu   sync.Mutex
	keys []int64
	lag  time.Duration
	// failAfterDelete reports an error once the rows are already gone, like a
	// connection that drops before the server's reply arrives.
	failAfterDelete bool
	// onRead, if set, is called before a part is read, with its first key.
	onRead func(first int64) error
}

func newMemSource(n int) *memSource {
	s := &memSource{}
	for i := 1; i <= n; i++ {
		s.keys = append(s.keys, int64(i))
	}
	return s
}

func (s *memSource) ReadChunk(_ context.Context, cursor any, limit int) (*core.Chunk, error) {
	return s.read(cursor, 0, math.MaxInt64, limit)
}

// read returns rows with keys after the cursor, or after if there is none, and
// up to through.
func (s *memSource) read(cursor any, after, through int64, limit int) (*core.Chunk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &core.Chunk{Columns: []core.Column{{Name: "id", Kind: core.KindInt}}}
	if cursor == nil {
		// Start with an empty window, which must not end the run.
		c.Cursor = after
		return c, nil
	}
	for _, k := range s.keys {
		if k > cursor.(int64) && k <= through && c.Len() < limit {
			c.Rows = append(c.Rows, []any{k})
			c.Keys = append(c.Keys, k)
			c.Cursor = k
		}
	}
	if c.Len() == 0 {
		return nil, nil
	}
	return c, nil
}

func (s *memSource) DeleteChunk(_ context.Context, c *core.Chunk) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	drop := map[int64]bool{}
	for _, k := range c.Keys {
		drop[k.(int64)] = true
	}
	var kept []int64
	for _, k := range s.keys {
		if !drop[k] {
			kept = append(kept, k)
		}
	}
	n := int64(len(s.keys) - len(kept))
	s.keys = kept
	if s.failAfterDelete {
		return 0, errors.New("connection lost")
	}
	return n, nil
}

func (s *memSource) Lag(context.Context) (time.Duration, error) { return s.lag, nil }
func (s *memSource) Close() error                               { return nil }

// flakySink fails the Nth Put.
type flakySink struct {
	core.Sink
	mu           sync.Mutex
	failOn, puts int
}

func (f *flakySink) Put(ctx context.Context, name string, data []byte) error {
	f.mu.Lock()
	f.puts++
	fail := f.puts == f.failOn
	f.mu.Unlock()
	if fail {
		return errors.New("injected put failure")
	}
	return f.Sink.Put(ctx, name, data)
}

// corruptSink stores chunk data with a flipped byte.
type corruptSink struct{ core.Sink }

func (s corruptSink) Put(ctx context.Context, name string, data []byte) error {
	if filepath.Ext(name) == ".jsonl" {
		data = bytes.Clone(data)
		data[0] ^= 0xff
	}
	return s.Sink.Put(ctx, name, data)
}

func newSink(t *testing.T) (core.Sink, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := local.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func runner(src core.Source, sink core.Sink, mode core.Mode) *core.Runner {
	return &core.Runner{
		Source:  src,
		Sink:    sink,
		Encoder: format.JSONL{},
		Options: core.Options{Job: "job", Mode: mode, ChunkSize: 10, Logger: slog.New(slog.DiscardHandler)},
	}
}

// setups are the ways of running a job that must all be equally safe.
var setups = []setup{{1, 1}, {4, 1}, {1, 4}, {4, 4}}

type setup struct{ workers, readers int }

func (su setup) runner(src core.Source, sink core.Sink, mode core.Mode) *core.Runner {
	r := runner(src, sink, mode)
	r.Options.Workers, r.Options.Readers = su.workers, su.readers
	return r
}

// otherSetup returns a setup with another number of readers than setup i, to
// resume a job with.
func otherSetup(i int) setup { return setups[(i+2)%len(setups)] }

// archived returns the distinct rows found in the archive, and the total.
func archived(t *testing.T, dir string) (distinct map[string]bool, total int) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "job", "chunk-*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	distinct = map[string]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range bytes.Fields(b) {
			distinct[string(line)] = true
			total++
		}
	}
	return distinct, total
}

func TestArchiveMovesEveryRow(t *testing.T) {
	for _, su := range setups {
		sink, dir := newSink(t)
		src := newMemSource(95)
		st, err := su.runner(src, sink, core.ModeArchive).Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		// Several readers end a chunk where their part ends, so they make more.
		if st.Status != core.StatusCompleted || st.Rows != 95 || st.Deleted != 95 || su.readers == 1 && st.NextSeq != 10 {
			t.Fatalf("%+v: unexpected state: %+v", su, st)
		}
		if rows, total := archived(t, dir); len(src.keys) != 0 || len(rows) != 95 || total != 95 {
			t.Fatalf("%+v: %d rows left, %d archived (%d distinct)", su, len(src.keys), total, len(rows))
		}
		if _, err := os.Stat(filepath.Join(dir, "job", "chunk-00000009.manifest.json")); err != nil {
			t.Fatalf("missing manifest: %v", err)
		}
	}
}

func TestArchiveRescansFromStartOnNextRun(t *testing.T) {
	sink, _ := newSink(t)
	src := newMemSource(5)
	if _, err := runner(src, sink, core.ModeArchive).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A row with a key below the saved cursor becomes eligible later.
	src.keys = []int64{2}
	st, err := runner(src, sink, core.ModeArchive).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(src.keys) != 0 || st.Rows != 6 {
		t.Fatalf("late row was skipped: keys=%v state=%+v", src.keys, st)
	}
}

func TestCrashAfterDeleteNeverLosesRows(t *testing.T) {
	for i, su := range setups {
		sink, dir := newSink(t)
		src := newMemSource(95)
		src.failAfterDelete = true
		if _, err := su.runner(src, sink, core.ModeArchive).Run(context.Background()); err == nil {
			t.Fatal("expected the injected failure")
		}
		src.failAfterDelete = false
		if _, err := otherSetup(i).runner(src, sink, core.ModeArchive).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if rows, _ := archived(t, dir); len(rows) != 95 {
			t.Fatalf("%+v: archive holds %d distinct rows, want 95", su, len(rows))
		}
	}
}

// Wherever storage fails, every row must still be in the source or the archive.
func TestStorageFailureNeverLosesRows(t *testing.T) {
	for i, su := range setups {
		for failOn := 2; failOn <= 30; failOn++ {
			sink, dir := newSink(t)
			src := newMemSource(95)
			r := su.runner(src, &flakySink{Sink: sink, failOn: failOn}, core.ModeArchive)
			if _, err := r.Run(context.Background()); err == nil {
				t.Fatalf("put %d: expected an error", failOn)
			}
			if _, err := otherSetup(i).runner(src, sink, core.ModeArchive).Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			if rows, _ := archived(t, dir); len(rows) != 95 || len(src.keys) != 0 {
				t.Fatalf("%+v, put %d: archive holds %d distinct rows, %d left in source",
					su, failOn, len(rows), len(src.keys))
			}
		}
	}
}

func TestChecksumMismatchPreventsDelete(t *testing.T) {
	sink, _ := newSink(t)
	src := newMemSource(5)
	if _, err := runner(src, corruptSink{sink}, core.ModeArchive).Run(context.Background()); err == nil {
		t.Fatal("expected a checksum mismatch")
	}
	if len(src.keys) != 5 {
		t.Fatal("rows were deleted after a checksum mismatch")
	}
}

func TestCopyResumesWithoutDuplicates(t *testing.T) {
	sink, dir := newSink(t)
	src := newMemSource(25)
	// Puts: 1 initial state, 2-4 the first chunk, 5 the second chunk's data.
	st, err := runner(src, &flakySink{Sink: sink, failOn: 5}, core.ModeCopy).Run(context.Background())
	if err == nil || st.Status != core.StatusFailed || st.Rows != 10 {
		t.Fatalf("unexpected first run: %v %+v", err, st)
	}
	st, err = runner(src, sink, core.ModeCopy).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rows, total := archived(t, dir)
	if st.Rows != 25 || st.RunRows != 15 || len(src.keys) != 25 || len(rows) != 25 || total != 25 {
		t.Fatalf("unexpected resume: %+v, %d rows in source, %d archived", st, len(src.keys), total)
	}
}

func TestCopyRejectsParallelWorkers(t *testing.T) {
	sink, _ := newSink(t)
	r := runner(newMemSource(5), sink, core.ModeCopy)
	r.Options.Workers = 2
	if _, err := r.Run(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
}

func TestPurgeNeedsNoSink(t *testing.T) {
	src := newMemSource(12)
	st, err := runner(src, nil, core.ModePurge).Run(context.Background())
	if err != nil || st.Deleted != 12 || len(src.keys) != 0 {
		t.Fatalf("unexpected result: %v %+v, %d rows left", err, st, len(src.keys))
	}
}

func TestDryRunChangesNothing(t *testing.T) {
	sink, dir := newSink(t)
	src := newMemSource(25)
	r := runner(src, sink, core.ModeArchive)
	r.Options.DryRun = true
	st, err := r.Run(context.Background())
	if err != nil || st.RunRows != 25 || len(src.keys) != 25 {
		t.Fatalf("unexpected result: %v %+v, %d rows left", err, st, len(src.keys))
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("dry run wrote %d entries", len(entries))
	}
}

func TestHighLagPauses(t *testing.T) {
	sink, _ := newSink(t)
	src := newMemSource(5)
	src.lag = time.Minute
	r := runner(src, sink, core.ModeArchive)
	r.Options.MaxLag = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	st, err := r.Run(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || len(src.keys) != 5 || st.Status != core.StatusFailed {
		t.Fatalf("unexpected result: %v %+v, %d rows left", err, st, len(src.keys))
	}
}
