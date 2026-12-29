package mysql

import (
	"context"
	"math/bits"

	"github.com/tupora/tp-archiver/internal/core"
)

const (
	// partKeys is the size of a part when there is no ScanWindow.
	partKeys = 50000
	// partSample is how many keys are counted to guess where a part should end.
	partSample = 1000
	// partChunks is the size of a part with OrderBy, in chunks.
	partChunks = 10
)

// splitter hands out the parts of a table, in the order of the walk.
type splitter struct {
	*Source
	limit   int
	started bool
	from    any // where the last part ended, at first the first row of the walk
	last    any // the last row of the walk, or nil when it has been handed out
}

// Split implements core.Splitter. A part ends at a position in the walk, so
// rows with the same OrderBy value can be in different parts.
//
// The walk ends at the row that is last when the run starts. Rows that are
// added after it are left for the next run.
func (s *Source) Split(limit int) func(context.Context) (core.Reader, error) {
	// Every reader and worker should keep its connection between queries.
	s.db.SetMaxIdleConns(64)
	sp := &splitter{Source: s, limit: limit}
	return sp.next
}

func (s *splitter) next(ctx context.Context) (core.Reader, error) {
	part := *s.Source
	part.after = s.from
	if !s.started {
		var err error
		if s.from, err = s.edge(ctx, ""); err != nil {
			return nil, err
		}
		if s.last, err = s.edge(ctx, " DESC"); err != nil {
			return nil, err
		}
		s.started = true
	}
	if s.from == nil || s.last == nil {
		return nil, nil
	}

	end, bounded, err := s.partEnd(ctx)
	if err != nil {
		return nil, err
	}
	if bounded {
		part.cfg.ScanWindow = 0 // the whole part is one window
	}
	part.through = end
	s.from = end
	if end == nil {
		part.through = s.last
		s.last = nil
	}
	return &part, nil
}

// partEnd returns where the next part should end, or nil if it should run to
// the last row. It also reports whether the part is known to be no larger than
// one scan window.
func (s *splitter) partEnd(ctx context.Context) (end any, bounded bool, err error) {
	if s.cfg.OrderBy != "" {
		end, err = s.seek(ctx, s.from, s.last, partChunks*s.limit)
		return end, true, err
	}
	size := s.cfg.ScanWindow
	if size <= 0 {
		size = partKeys
	}
	first, isInt := toUint(s.from)
	if isInt {
		// Counting reads every key in the part, and for a primary key that means
		// reading the rows. With integers it is enough to count a few and assume
		// that the others are as far apart. Differences between keys that were
		// converted from int64 come out right.
		last, _ := toUint(s.last)
		if last-first <= uint64(size) {
			return nil, true, nil
		}
		n := min(size, partSample)
		sample, err := s.seek(ctx, s.from, s.last, n)
		if err != nil || sample == nil {
			return nil, true, err
		}
		near, _ := toUint(sample)
		if width, ok := partWidth(near-first, uint64(size/n), uint64(size), last-first); ok {
			end = first + width
			if _, signed := s.last.(int64); signed {
				end = int64(first + width)
			}
			return end, width <= uint64(size), nil
		}
	}
	end, err = s.seek(ctx, s.from, s.last, size)
	return end, true, err
}

// partWidth multiplies the distance between two keys, unless the result cannot
// be trusted. A gap in the keys makes it far too large, which could put most
// of the table in one part. So it must be at most size, which is small enough
// for any table, or a small share of the remaining keys.
func partWidth(distance, times, size, remaining uint64) (uint64, bool) {
	over, width := bits.Mul64(distance, times)
	return width, over == 0 && (width <= size || width <= remaining/16)
}

func toUint(v any) (uint64, bool) {
	switch x := v.(type) {
	case int64:
		return uint64(x), true
	case uint64:
		return x, true
	}
	return 0, false
}

// edge returns the first position of the walk, or the last one when suffix is
// " DESC". It is nil when there are no rows. With OrderBy only matching rows
// count, because the index usually leads straight to them.
func (s *Source) edge(ctx context.Context, suffix string) (any, error) {
	q := "SELECT " + s.fields(s.order(""), false) + " FROM " + quote(s.cfg.Table)
	if s.cfg.OrderBy != "" && s.cfg.Where != "" {
		q += " WHERE (" + s.cfg.Where + ")"
	}
	found, err := s.query(ctx, q+" ORDER BY "+s.order(suffix)+" LIMIT 1", nil)
	if err != nil || found.Len() == 0 {
		return nil, err
	}
	return s.lastCursor(found)
}
