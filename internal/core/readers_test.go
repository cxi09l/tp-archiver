package core_test

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
)

const memPartKeys = 17 // not a multiple of the chunk size

// memPart is the part of a memSource with memPartKeys keys after one key.
type memPart struct {
	*memSource
	after int64
}

func (s *memSource) Split(int) func(context.Context) (core.Reader, error) {
	var after, last int64
	return func(context.Context) (core.Reader, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if after == 0 && len(s.keys) > 0 {
			last = s.keys[len(s.keys)-1]
		}
		if after >= last {
			return nil, nil
		}
		p := memPart{s, after}
		after += memPartKeys
		return p, nil
	}
}

func (p memPart) ReadChunk(_ context.Context, cursor any, limit int) (*core.Chunk, error) {
	if p.onRead != nil {
		if err := p.onRead(p.after + 1); err != nil {
			return nil, err
		}
	}
	return p.read(cursor, p.after, p.after+memPartKeys, limit)
}

func TestReadersReadAtTheSameTime(t *testing.T) {
	const readers = 3
	src := newMemSource(95)
	var arrived atomic.Int32
	all := make(chan struct{})
	src.onRead = func(int64) error {
		if arrived.Add(1) == readers {
			close(all)
		}
		select {
		case <-all:
			return nil
		case <-time.After(10 * time.Second):
			return errors.New("the other readers did not start")
		}
	}
	if _, err := (setup{1, readers}).runner(src, nil, core.ModePurge).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(src.keys) != 0 {
		t.Fatalf("%d rows left", len(src.keys))
	}
}

// A failing reader must not disturb chunks that are already being processed:
// what was archived is also deleted, so nothing is archived twice.
func TestReaderFailureKeepsArchiveExact(t *testing.T) {
	for _, workers := range []int{1, 4} {
		sink, dir := newSink(t)
		src := newMemSource(95)
		broken := errors.New("injected read failure")
		src.onRead = func(first int64) error {
			if first > 3*memPartKeys {
				return broken
			}
			return nil
		}
		st, err := (setup{workers, 4}).runner(src, sink, core.ModeArchive).Run(context.Background())
		if !errors.Is(err, broken) || st.Status != core.StatusFailed {
			t.Fatalf("unexpected result: %v %+v", err, st)
		}
		if _, total := archived(t, dir); total != 95-len(src.keys) || int64(total) != st.Deleted {
			t.Fatalf("%d rows archived, %d left in source, state %+v", total, len(src.keys), st)
		}

		src.onRead = nil
		if _, err := (setup{workers, 2}).runner(src, sink, core.ModeArchive).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if rows, total := archived(t, dir); len(src.keys) != 0 || len(rows) != 95 || total != 95 {
			t.Fatalf("%d rows left, %d archived (%d distinct)", len(src.keys), total, len(rows))
		}
	}
}

func TestReadersFinishEmptyAndSmallTables(t *testing.T) {
	for _, n := range []int{0, 1} {
		sink, _ := newSink(t)
		st, err := (setup{4, 4}).runner(newMemSource(n), sink, core.ModeArchive).Run(context.Background())
		if err != nil || st.Status != core.StatusCompleted || st.Deleted != int64(n) {
			t.Fatalf("%d rows: unexpected result: %v %+v", n, err, st)
		}
	}
}

func TestReadersStopAtMaxRunTime(t *testing.T) {
	sink, _ := newSink(t)
	src := newMemSource(95)
	r := (setup{1, 4}).runner(src, sink, core.ModeArchive)
	r.Options.MaxRunTime = time.Nanosecond
	st, err := r.Run(context.Background())
	if err != nil || st.Status != core.StatusPartial || len(src.keys) != 95 {
		t.Fatalf("unexpected result: %v %+v, %d rows left", err, st, len(src.keys))
	}
}

func TestReadersDryRun(t *testing.T) {
	sink, dir := newSink(t)
	src := newMemSource(95)
	r := (setup{1, 4}).runner(src, sink, core.ModeArchive)
	r.Options.DryRun = true
	st, err := r.Run(context.Background())
	if err != nil || st.RunRows != 95 || len(src.keys) != 95 {
		t.Fatalf("unexpected result: %v %+v, %d rows left", err, st, len(src.keys))
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("dry run wrote %d entries", len(entries))
	}
}

// Copy resumes from the cursor, so a run with several readers must not leave
// one behind that a later copy job of the same name could start from.
func TestReadersLeaveNoCursor(t *testing.T) {
	sink, _ := newSink(t)
	if _, err := runner(newMemSource(5), sink, core.ModeArchive).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st, err := core.LoadState(context.Background(), sink, "job"); err != nil || st.Cursor != int64(5) {
		t.Fatalf("one reader: unexpected state: %v %+v", err, st)
	}
	if _, err := (setup{1, 2}).runner(newMemSource(95), sink, core.ModeArchive).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st, err := core.LoadState(context.Background(), sink, "job"); err != nil || st.Cursor != nil {
		t.Fatalf("two readers: unexpected state: %v %+v", err, st)
	}
}

func TestSeveralReadersAreRefused(t *testing.T) {
	sink, _ := newSink(t)
	if _, err := (setup{1, 2}).runner(newMemSource(5), sink, core.ModeCopy).Run(context.Background()); err == nil {
		t.Fatal("copy mode: expected an error")
	}
	noSplit := struct{ core.Source }{newMemSource(5)}
	if _, err := (setup{1, 2}).runner(noSplit, sink, core.ModeArchive).Run(context.Background()); err == nil {
		t.Fatal("source without Split: expected an error")
	}
}
