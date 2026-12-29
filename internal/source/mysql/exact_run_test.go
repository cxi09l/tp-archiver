package mysql

import (
	"context"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// TestExactRun runs whole jobs on a table with DECIMAL keys and text that needs
// checks. When a row has text that Unicode cannot express, a job that keeps a
// copy must stop, and must not delete that row.
func TestExactRun(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    core.Mode
		cfg     Config
		readers int
	}{
		{"archive", core.ModeArchive, Config{ScanWindow: 300}, 1},
		{"archive, 3 readers", core.ModeArchive, Config{ScanWindow: 300}, 3},
		{"archive, order_by", core.ModeArchive, Config{OrderBy: "k2"}, 1},
		{"archive, chunks cut short", core.ModeArchive, Config{ScanWindow: 300, MaxChunkBytes: 2000}, 1},
		{"purge, keys only", core.ModePurge, Config{OrderBy: "k2", KeysOnly: true}, 1},
		{"purge, keys only, 3 readers", core.ModePurge, Config{OrderBy: "k2", KeysOnly: true}, 3},
	} {
		for _, bad := range []bool{false, true} {
			name := tc.name
			if bad {
				name += ", unmapped text"
			}
			t.Run(name, func(t *testing.T) {
				db, dsn, exec := exactTable(t, `k DECIMAL(20,0) PRIMARY KEY, k2 VARCHAR(20) CHARACTER SET gbk NOT NULL, n INT,
					note TEXT CHARACTER SET gbk, KEY (k2)`)
				numbered(exec, "1000000000000000", "")
				exec("UPDATE tp_test_exact SET note = ?", "订单?")
				if bad {
					exec("UPDATE tp_test_exact SET note = _gbk 0xA140 WHERE n = 500")
				}
				tc.cfg.DSN, tc.cfg.Key = dsn, "k"
				tc.cfg.Purge = tc.mode == core.ModePurge
				s := openExact(t, tc.cfg)
				sink, err := local.New(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				r := &core.Runner{Source: s, Sink: sink, Encoder: format.Parquet{},
					Options: core.Options{Job: "exact", Mode: tc.mode, ChunkSize: 90, Workers: 2, Readers: tc.readers}}
				st, err := r.Run(context.Background())

				var left, badLeft int64
				if err := db.QueryRow("SELECT COUNT(*), COALESCE(SUM(n = 500), 0) FROM tp_test_exact").Scan(&left, &badLeft); err != nil {
					t.Fatal(err)
				}
				if bad && !tc.cfg.KeysOnly {
					if err == nil || badLeft != 1 {
						t.Fatalf("the job ended with %v, and %d rows with unmapped text are left", err, badLeft)
					}
					return
				}
				if err != nil || left != 0 || st.Rows != 1000 || st.Deleted != 1000 {
					t.Fatalf("%d rows left, %+v, %v", left, st, err)
				}
			})
		}
	}
}

// TestExactPurgeAmbiguousKeys checks that reading only keys still checks them.
func TestExactPurgeAmbiguousKeys(t *testing.T) {
	_, dsn, exec := exactTable(t, "k VARCHAR(4) CHARACTER SET cp932 COLLATE cp932_bin PRIMARY KEY, n INT NOT NULL, KEY (n)")
	exec("INSERT INTO tp_test_exact VALUES (_cp932 0x8790, 1), (_cp932 0x81E0, 2)")
	s := openExact(t, Config{DSN: dsn, Key: "k", OrderBy: "n", KeysOnly: true})
	if c, err := s.ReadChunk(context.Background(), nil, 1); err == nil {
		t.Fatalf("read %v, want an error", c.Rows)
	}
}

// TestExactEmptyStringIsNull checks that the text check does not depend on an
// SQL mode of MariaDB in which ” means NULL.
func TestExactEmptyStringIsNull(t *testing.T) {
	db, dsn, exec := exactTable(t, "id INT PRIMARY KEY, note TEXT CHARACTER SET gbk")
	exec("INSERT INTO tp_test_exact VALUES (1, '订单'), (2, '订单?')")
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Params = map[string]string{"sql_mode": "'EMPTY_STRING_IS_NULL'"}
	if other, err := connect(context.Background(), cfg.FormatDSN()); err != nil {
		t.Skipf("the server does not have the mode: %v", err)
	} else {
		other.Close()
	}
	if rows := archiveAll(t, db, openExact(t, Config{DSN: cfg.FormatDSN(), Key: "id"}), 1); len(rows) != 2 {
		t.Fatalf("got %q", rows)
	}
}

// TestExactEnums checks the types that hold text without being text types.
func TestExactEnums(t *testing.T) {
	db, dsn, exec := exactTable(t, "id INT PRIMARY KEY, e ENUM('订单','?') CHARACTER SET gbk, s SET('订','单') CHARACTER SET gbk")
	exec("INSERT INTO tp_test_exact VALUES (1, '订单', '订,单'), (2, '?', ''), (3, NULL, NULL)")
	rows := archiveAll(t, db, openExact(t, Config{DSN: dsn, Key: "id"}), 2)
	if len(rows) != 3 || rows[0][1] != "订单" || rows[0][2] != "订,单" || rows[1][1] != "?" || rows[1][2] != "" || rows[2][1] != nil {
		t.Fatalf("got %q", rows)
	}
}
