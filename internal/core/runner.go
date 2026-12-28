package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// Options configures one run of a job.
type Options struct {
	Job       string
	Mode      Mode
	ChunkSize int
	// Workers is how many chunks are written, verified and deleted at once.
	// Zero means one. Copy mode allows only one.
	Workers int
	// Sleep is the pause between reading chunks.
	Sleep time.Duration
	// MaxLag stops new chunks from starting while replication lag is above
	// it. Zero disables.
	MaxLag time.Duration
	// MaxRunTime stops the run cleanly once exceeded. Zero disables.
	MaxRunTime time.Duration
	// DryRun reads and counts rows but writes and deletes nothing.
	DryRun bool
	Logger *slog.Logger
}

// Runner moves rows from a Source to a Sink in chunks. One goroutine reads,
// and a pool of workers processes the chunks.
//
// For every chunk a worker writes the data, reads it back to verify the
// checksum, writes a manifest, saves the checkpoint, and only then deletes the
// rows. Saving before deleting matters: it retires the chunk's object name, so
// no later run can overwrite the only copy of deleted rows. A crash can leave
// a chunk archived twice, but never lost.
//
// Two runs of the same job must not overlap.
type Runner struct {
	Source  Source
	Sink    Sink // may be nil in purge mode
	Encoder Encoder
	Options Options

	log *slog.Logger
	mu  sync.Mutex // guards st, and orders writes of the checkpoint
	st  State
}

// Run executes the job until the source has no more eligible rows, the
// context is cancelled, or MaxRunTime is reached.
func (r *Runner) Run(ctx context.Context) (State, error) {
	o := r.Options
	r.log = o.Logger
	if r.log == nil {
		r.log = slog.Default()
	}
	r.log = r.log.With("job", o.Job, "mode", string(o.Mode))
	r.st = State{Job: o.Job}

	if o.ChunkSize <= 0 {
		return r.st, errors.New("chunk size must be positive")
	}
	if o.Mode == ModeCopy && o.Workers > 1 {
		// Chunks finish out of order, so the resume cursor could skip one.
		return r.st, errors.New("copy mode supports only one worker")
	}
	if o.Mode != ModePurge && (r.Sink == nil || r.Encoder == nil) {
		return r.st, fmt.Errorf("mode %q needs a sink and an encoder", o.Mode)
	}
	if r.Sink != nil {
		prev, err := LoadState(ctx, r.Sink, o.Job)
		switch {
		case err == nil:
			r.st = prev
		case !errors.Is(err, ErrNotFound):
			return r.st, fmt.Errorf("load state: %w", err)
		}
	}

	start := time.Now()
	r.st.Status = StatusRunning
	r.st.StartedAt = start.UTC()
	r.st.RunRows = 0
	r.st.LastError = ""
	if err := r.save(ctx); err != nil {
		return r.st, err
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, o.Workers))
	status, err := r.loop(gctx, g, start)
	// A worker's error cancels gctx, so it is the cause of any loop error.
	if werr := g.Wait(); werr != nil {
		err = werr
	}
	if err != nil {
		r.st.Status = StatusFailed
		r.st.LastError = err.Error()
		// The run context may already be cancelled; still record the failure.
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if serr := r.save(sctx); serr != nil {
			r.log.Error("could not record failure", "error", serr)
		}
		return r.st, err
	}
	r.st.Status = status
	return r.st, r.save(ctx)
}

// save writes the checkpoint. Callers hold mu while workers are running.
func (r *Runner) save(ctx context.Context) error {
	if r.Sink == nil || r.Options.DryRun {
		return nil
	}
	r.st.UpdatedAt = time.Now().UTC()
	if err := SaveState(ctx, r.Sink, r.st); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	return nil
}

// loop reads chunks and hands them to the workers in g.
func (r *Runner) loop(ctx context.Context, g *errgroup.Group, start time.Time) (string, error) {
	o := r.Options

	// Archive and purge remove what they process, so every run rescans from
	// the start: a row early in the order may have become eligible since the
	// last run. Copy leaves rows in place, so it must resume.
	var cursor any
	if o.Mode == ModeCopy {
		cursor = r.st.Cursor
	}

	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if o.MaxRunTime > 0 && time.Since(start) >= o.MaxRunTime {
			r.log.Info("max run time reached, stopping")
			return StatusPartial, nil
		}
		if o.MaxLag > 0 {
			lag, err := r.Source.Lag(ctx)
			if err != nil {
				return "", fmt.Errorf("check replica lag: %w", err)
			}
			if lag > o.MaxLag {
				r.log.Info("replica lag too high, pausing", "lag", lag.String(), "max_lag", o.MaxLag.String())
				if err := sleep(ctx, time.Second); err != nil {
					return "", err
				}
				continue
			}
		}

		chunk, err := r.Source.ReadChunk(ctx, cursor, o.ChunkSize)
		if err != nil {
			return "", fmt.Errorf("read chunk: %w", err)
		}
		if chunk == nil {
			return StatusCompleted, nil
		}
		cursor = chunk.Cursor
		if chunk.Len() > 0 {
			if o.DryRun {
				r.st.RunRows += int64(chunk.Len())
				r.log.Info("dry run: would process chunk", "rows", chunk.Len())
			} else {
				r.mu.Lock()
				seq := r.st.NextSeq
				r.st.NextSeq++
				r.mu.Unlock()
				g.Go(func() error { return r.process(ctx, seq, chunk) })
			}
		}
		if err := sleep(ctx, o.Sleep); err != nil {
			return "", err
		}
	}
}

// process takes one chunk through write, verify, checkpoint and delete.
func (r *Runner) process(ctx context.Context, seq int, chunk *Chunk) error {
	// An earlier chunk may have failed while this one was queued. Going on
	// would move the copy cursor past the failed chunk.
	if err := ctx.Err(); err != nil {
		return err
	}
	mode := r.Options.Mode
	n := int64(chunk.Len())

	if mode != ModePurge {
		if err := r.write(ctx, seq, chunk); err != nil {
			return err
		}
	}
	// NextSeq is already past seq, so this save retires the chunk's name.
	err := r.update(ctx, func(st *State) {
		st.Rows += n
		st.RunRows += n
		st.Cursor = chunk.Cursor
	})
	if err != nil {
		return err
	}

	if mode != ModeCopy {
		deleted, err := r.Source.DeleteChunk(ctx, chunk)
		if err != nil {
			return fmt.Errorf("delete chunk: %w", err)
		}
		if err := r.update(ctx, func(st *State) { st.Deleted += deleted }); err != nil {
			return err
		}
		if deleted != n {
			r.log.Warn("some rows changed after they were read and were not deleted", "read", n, "deleted", deleted)
		}
	}
	r.log.Info("chunk done", "seq", seq, "rows", n)
	return nil
}

func (r *Runner) update(ctx context.Context, change func(*State)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	change(&r.st)
	return r.save(ctx)
}

// write stores a chunk and its manifest, verifying the stored bytes.
func (r *Runner) write(ctx context.Context, seq int, chunk *Chunk) error {
	data, err := r.Encoder.Encode(chunk)
	if err != nil {
		return fmt.Errorf("encode chunk: %w", err)
	}
	sum := checksum(data)
	base := fmt.Sprintf("%s/chunk-%08d", r.Options.Job, seq)
	object := base + r.Encoder.Ext()

	if err := r.Sink.Put(ctx, object, data); err != nil {
		return fmt.Errorf("write %s: %w", object, err)
	}
	stored, err := r.Sink.Get(ctx, object)
	if err != nil {
		return fmt.Errorf("verify %s: %w", object, err)
	}
	if got := checksum(stored); got != sum {
		return fmt.Errorf("verify %s: checksum mismatch (wrote %s, read %s)", object, sum, got)
	}

	manifest, err := json.MarshalIndent(Manifest{
		Job:       r.Options.Job,
		Seq:       seq,
		Object:    object,
		Rows:      chunk.Len(),
		Bytes:     len(data),
		SHA256:    sum,
		FirstKey:  chunk.Keys[0],
		LastKey:   chunk.Keys[chunk.Len()-1],
		CreatedAt: time.Now().UTC(),
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := r.Sink.Put(ctx, base+".manifest.json", manifest); err != nil {
		return fmt.Errorf("write manifest for %s: %w", object, err)
	}
	return nil
}

func checksum(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
