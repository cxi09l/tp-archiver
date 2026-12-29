package core_test

import (
	"context"
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
)

// wideSource has one chunk of wide rows, and records how much memory is in use
// when it is asked to delete them.
type wideSource struct {
	*memSource
	rows, rowSize int
	atDelete      uint64
}

func (s *wideSource) ReadChunk(_ context.Context, cursor any, _ int) (*core.Chunk, error) {
	if cursor != nil {
		return nil, nil
	}
	c := &core.Chunk{Columns: []core.Column{{Name: "id", Kind: core.KindInt}, {Name: "body"}}, Cursor: int64(s.rows)}
	for i := range s.rows {
		c.Rows = append(c.Rows, []any{int64(i), strings.Repeat("x", s.rowSize)})
		c.Keys = append(c.Keys, int64(i))
	}
	return c, nil
}

func (s *wideSource) DeleteChunk(_ context.Context, c *core.Chunk) (int64, error) {
	s.atDelete = heap()
	return int64(len(c.Keys)), nil
}

func heap() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// checkSink records how much memory is in use when a chunk is read back.
type checkSink struct {
	core.Sink
	atVerify uint64
}

func (s *checkSink) Get(ctx context.Context, name string, w io.Writer) error {
	if strings.HasSuffix(name, ".jsonl") {
		s.atVerify = max(s.atVerify, heap())
	}
	return s.Sink.Get(ctx, name, w)
}

// A slow delete must not hold on to the data, and verifying must not add to it.
func TestArchiveFreesMemory(t *testing.T) {
	const size = 64 << 20
	inner, _ := newSink(t)
	sink := &checkSink{Sink: inner}
	src := &wideSource{memSource: newMemSource(0), rows: 64, rowSize: size / 64}
	before := heap()
	st, err := runner(src, sink, core.ModeArchive).Run(context.Background())
	if err != nil || st.Deleted != 64 {
		t.Fatalf("%+v, %v", st, err)
	}
	if sink.atVerify > before+size/4 {
		t.Errorf("%d MB in use while verifying", (sink.atVerify-before)>>20)
	}
	if src.atDelete > before+size/4 {
		t.Errorf("%d MB in use while deleting", (src.atDelete-before)>>20)
	}
}
