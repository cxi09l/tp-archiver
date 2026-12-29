package mysql

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// rowRecorder is an encoder that counts how often it was given each key.
type rowRecorder struct {
	format.JSONL
	mu   sync.Mutex
	seen map[string]int
}

func (e *rowRecorder) Encode(c *core.Chunk) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, key := range c.Keys {
		e.seen[fmt.Sprint(key)]++
	}
	return e.JSONL.Encode(c)
}

// TestExactEnumDuringRun changes the column that rows are walked by to an ENUM
// or SET after a job has started.
func TestExactEnumDuringRun(t *testing.T) {
	for _, typ := range []string{"ENUM", "SET"} {
		t.Run(typ, func(t *testing.T) {
			ctx := context.Background()
			_, dsn, exec := exactTable(t, "id INT PRIMARY KEY, v VARCHAR(10) NOT NULL, KEY (v)")
			exec("INSERT INTO tp_test_exact VALUES (1, 'new'), (2, 'done'), (3, 'archived')")
			s := openExact(t, Config{DSN: dsn, Key: "id", OrderBy: "v"})
			c, err := s.ReadChunk(ctx, nil, 1)
			if err != nil {
				t.Fatal(err)
			}
			exec("ALTER TABLE tp_test_exact MODIFY v " + typ + "('new','done','archived') NOT NULL")
			if c, err := s.ReadChunk(ctx, c.Cursor, 1); err == nil || !strings.Contains(err.Error(), "ENUM or SET") {
				t.Fatalf("got the chunk %v and the error %v", c, err)
			}
		})
	}
}

// TestExactEnumWalk checks that a table is not walked by an ENUM or SET column.
// The server sorts those by member number and compares them with text by
// alphabet, so a walk would leave rows out without an error. The members here
// are in a different order by number than by alphabet.
func TestExactEnumWalk(t *testing.T) {
	const members = "('new','done','archived')"
	for _, typ := range []string{"ENUM", "SET"} {
		for _, tc := range []struct {
			name    string
			cfg     Config
			mode    core.Mode
			readers int
		}{
			{"order_by", Config{Key: "id", OrderBy: "v"}, core.ModeArchive, 1},
			{"order_by, 3 readers", Config{Key: "id", OrderBy: "v"}, core.ModeArchive, 3},
			{"key", Config{Key: "v"}, core.ModeArchive, 1},
			{"key, 3 readers", Config{Key: "v"}, core.ModeArchive, 3},
			{"key, copy", Config{Key: "v"}, core.ModeCopy, 1},
		} {
			t.Run(typ+" "+tc.name, func(t *testing.T) {
				ctx := context.Background()
				db, dsn, exec := exactTable(t, "id INT NOT NULL, v "+typ+members+" NOT NULL, KEY (id), KEY (v)")
				total := 3 // a key is unique
				if tc.cfg.OrderBy != "" {
					total = 15
				}
				for id := range total {
					exec("INSERT INTO tp_test_exact VALUES (?, ELT(?, 'new', 'done', 'archived'))", id+1, id%3+1)
				}
				tc.cfg.DSN, tc.cfg.Table = dsn, "tp_test_exact"
				s, err := Open(ctx, tc.cfg)
				if err != nil {
					if !strings.Contains(err.Error(), `column "v"`) || !strings.Contains(err.Error(), "ENUM or SET") {
						t.Fatalf("the error does not explain the problem: %v", err)
					}
					return
				}
				defer s.Close()

				// It was not refused. Show what that leads to.
				sink, err := local.New(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				rec := &rowRecorder{seen: map[string]int{}}
				r := &core.Runner{Source: s, Sink: sink, Encoder: rec,
					Options: core.Options{Job: "enum", Mode: tc.mode, ChunkSize: 2, Workers: 1, Readers: tc.readers}}
				_, err = r.Run(ctx)
				var left int
				if err := db.QueryRow("SELECT COUNT(*) FROM tp_test_exact").Scan(&left); err != nil {
					t.Fatal(err)
				}
				t.Fatalf("not refused: the job ended with the error %v, read %d of %d rows (times read: %v), and left %d in the table",
					err, len(rec.seen), total, rec.seen, left)
			})
		}
	}
}
