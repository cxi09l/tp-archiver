package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// TestExactInvisible runs whole jobs on a table that has both text that needs
// checks and invisible columns. The text check is the last column of a query,
// so it must not be mistaken for an invisible column, whatever that holds.
func TestExactInvisible(t *testing.T) {
	const (
		null   = ", nothing INT INVISIBLE"
		number = ", num INT INVISIBLE"
		text   = ", hidden VARCHAR(20) CHARACTER SET gbk INVISIBLE"
	)
	for _, tc := range []struct {
		name      string
		invisible string
		bad       string // the column that gets a value without a Unicode character
		want      string // the first row
	}{
		{name: "NULL last", invisible: text + number + null,
			want: `{"id":1,"note":"订单?","hidden":"单?","num":3,"nothing":null}`},
		{name: "number last", invisible: null + text + number,
			want: `{"id":1,"note":"订单?","nothing":null,"hidden":"单?","num":3}`},
		{name: "text last", invisible: number + null + text,
			want: `{"id":1,"note":"订单?","num":3,"nothing":null,"hidden":"单?"}`},
		{name: "unmapped visible text", invisible: text + number + null, bad: "note",
			want: `{"id":1,"note":"订单?","hidden":"单?","num":3,"nothing":null}`},
		{name: "unmapped invisible text", invisible: null + text + number, bad: "hidden",
			want: `{"id":1,"note":"订单?","nothing":null,"hidden":"单?","num":3}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, dsn, exec := invisibleTestDB(t)
			exec("CREATE TABLE tp_test_invisible (id INT PRIMARY KEY, note TEXT CHARACTER SET gbk" + tc.invisible + ")")
			exec("INSERT INTO tp_test_invisible (id, note, hidden, num) VALUES (1, '订单?', '单?', 3), (2, '订单?', '单?', 3)")
			if tc.bad != "" {
				exec("UPDATE tp_test_invisible SET " + tc.bad + " = _gbk 0xA140 WHERE id = 2")
			}
			s, err := Open(ctx, Config{DSN: dsn, Table: "tp_test_invisible", Key: "id", Deletes: true})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			sink, err := local.New(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			r := &core.Runner{Source: s, Sink: sink, Encoder: format.JSONL{},
				Options: core.Options{Job: "job", Mode: core.ModeArchive, ChunkSize: 1}}
			_, err = r.Run(ctx)

			var badLeft int
			if err := db.QueryRow("SELECT COUNT(*) FROM tp_test_invisible WHERE id = 2").Scan(&badLeft); err != nil {
				t.Fatal(err)
			}
			if tc.bad == "" {
				if err != nil || badLeft != 0 {
					t.Fatalf("the job ended with %v, and row 2 is left %d times", err, badLeft)
				}
			} else if err == nil || !strings.Contains(err.Error(), `"`+tc.bad+`"`) || badLeft != 1 {
				t.Fatalf("the job ended with %v, and row 2 is left %d times", err, badLeft)
			}
			// The reader may fail before the first chunk is stored. Then its row
			// must still be there.
			var got strings.Builder
			if err := sink.Get(ctx, "job/chunk-00000000.jsonl", &got); err != nil {
				var left int
				if err := db.QueryRow("SELECT COUNT(*) FROM tp_test_invisible WHERE id = 1").Scan(&left); err != nil {
					t.Fatal(err)
				}
				if tc.bad == "" || left != 1 {
					t.Fatalf("no archive of row 1, which is left %d times: %v", left, err)
				}
				return
			}
			if strings.TrimSpace(got.String()) != tc.want {
				t.Errorf("archived\n%swant\n%s", got.String(), tc.want)
			}
		})
	}
}

// TestExactInvisibleChange checks that text in a column that is added during a
// run is checked too, and that dropping the column does not stop the run.
func TestExactInvisibleChange(t *testing.T) {
	ctx := context.Background()
	_, dsn, exec := invisibleTestDB(t)
	exec("CREATE TABLE tp_test_invisible (id INT PRIMARY KEY, n INT)")
	exec("INSERT INTO tp_test_invisible VALUES (1, 1), (2, 2), (3, 3)")
	s, err := Open(ctx, Config{DSN: dsn, Table: "tp_test_invisible", Key: "id", Deletes: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.ReadChunk(ctx, nil, 1)
	if err != nil {
		t.Fatal(err)
	}

	exec("ALTER TABLE tp_test_invisible ADD late VARCHAR(20) CHARACTER SET gbk INVISIBLE")
	exec("UPDATE tp_test_invisible SET late = _gbk 0xA140 WHERE id = 2")
	if c, err := s.ReadChunk(ctx, c.Cursor, 1); err == nil {
		t.Fatalf("read %q, want an error", c.Rows)
	}
	exec("UPDATE tp_test_invisible SET late = '订单' WHERE id = 2")
	c, err = s.ReadChunk(ctx, c.Cursor, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Rows) != 1 || len(c.Rows[0]) != 3 || c.Rows[0][2] != "订单" {
		t.Fatalf("read %q", c.Rows)
	}

	exec("ALTER TABLE tp_test_invisible DROP late")
	c, err = s.ReadChunk(ctx, c.Cursor, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Rows) != 1 || len(c.Rows[0]) != 2 {
		t.Fatalf("read %q", c.Rows)
	}
}
