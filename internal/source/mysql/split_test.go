package mysql

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
)

func TestPartWidth(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		distance, times, size, remaining uint64
		want                             uint64
		ok                               bool
	}{
		{"dense keys", 1000, 50, 50000, 60000, 50000, true},
		{"sparse keys", 10000, 50, 50000, 1e9, 500000, true},
		{"sparse keys, near the end", 10000, 50, 50000, 600000, 500000, false},
		{"overflow", math.MaxUint64, 50, 50000, math.MaxUint64, 0, false},
	} {
		if got, ok := partWidth(tc.distance, tc.times, tc.size, tc.remaining); ok != tc.ok || ok && got != tc.want {
			t.Errorf("%s: got %d, %v", tc.name, got, ok)
		}
	}
}

// TestSplit checks on MySQL that the parts of a table hold every matching row
// exactly once. See TestArchiveIntegration.
func TestSplit(t *testing.T) {
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	ctx := context.Background()
	db, err := connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // the session variable below must apply to later statements
	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("SET SESSION cte_max_recursion_depth = 100000")

	const evenDate = "'2020-01-01' + INTERVAL n SECOND"
	for _, tc := range []struct {
		name    string
		keyType string
		rows    int
		key     string // SQL for the key of row n, which counts from 1
		date    string // SQL for the date of row n
		where   string
		orderBy bool
		window  int
		parts   int // the least number of parts, not counting empty ones
	}{
		{"dense keys", "INT", 20000, "n", evenDate, "", false, 2000, 10},
		{"no window", "INT", 60000, "n", evenDate, "", false, 0, 2},
		{"sparse keys", "BIGINT", 40000, "n * 1000", evenDate, "", false, 2000, 15},
		{"negative keys", "BIGINT", 20000, "n - 10000", evenDate, "", false, 2000, 10},
		{"widest range of keys", "BIGINT", 20000,
			"CASE n WHEN 1 THEN -9223372036854775808 WHEN 20000 THEN 9223372036854775807 ELSE n END", evenDate, "", false, 2000, 8},
		{"gap, then dense keys", "BIGINT UNSIGNED", 40000,
			"CASE n WHEN 1 THEN 1 WHEN 40000 THEN 18446744073709551615 ELSE n + 10000 END", evenDate, "", false, 2000, 2},
		{"text keys", "VARCHAR(40)", 20000, "MD5(n)", evenDate, "", false, 2000, 10},
		{"few matches", "INT", 20000, "n", evenDate, "n IN (1, 9999, 20000)", false, 2000, 3},
		{"no matches", "INT", 20000, "n", evenDate, "n < 0", false, 2000, 0},
		{"empty table", "INT", 0, "n", evenDate, "", false, 2000, 0},
		{"one row", "INT", 1, "n", evenDate, "", false, 2000, 1},
		{"order_by", "INT", 20000, "n", evenDate, "", true, 0, 20},
		{"order_by, unrelated to the key", "INT", 20000, "n",
			"'2020-01-01' + INTERVAL (n * 7919 % 20011) SECOND", "at < '2020-01-01 01:00:00'", true, 0, 3},
		{"order_by, all dates equal", "INT", 20000, "n", "'2020-01-01'", "", true, 0, 20},
		{"order_by, long ties", "INT", 20000, "n", "'2020-01-01' + INTERVAL (n % 3) DAY", "", true, 0, 20},
		{"order_by, NULL does not match", "INT", 5000, "n",
			"IF(n % 2, NULL, '2020-01-01' + INTERVAL n SECOND)", "at IS NOT NULL", true, 0, 2},
		{"order_by, few matches", "INT", 20000, "n", evenDate, "n IN (1, 9999, 20000)", true, 0, 3},
		{"order_by, no matches", "INT", 20000, "n", evenDate, "n < 0", true, 0, 0},
		{"order_by, empty table", "INT", 0, "n", evenDate, "", true, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec("DROP TABLE IF EXISTS tp_test_split")
			exec("CREATE TABLE tp_test_split (id " + tc.keyType + " PRIMARY KEY, n INT NOT NULL, at DATETIME, KEY (at))")
			defer exec("DROP TABLE tp_test_split")
			if tc.rows > 0 {
				exec(fmt.Sprintf(`INSERT INTO tp_test_split WITH RECURSIVE s (n) AS
					(SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < %d) SELECT %s, n, %s FROM s`, tc.rows, tc.key, tc.date))
			}
			where := tc.where
			if where == "" {
				where = "TRUE"
			}
			cfg := Config{DSN: dsn, Table: "tp_test_split", Key: "id", Where: tc.where, ScanWindow: tc.window, Deletes: true}
			if tc.orderBy {
				cfg.OrderBy = "at"
			}
			s, err := Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			// Take all parts before reading any, and read them in reverse: they
			// must not depend on each other.
			const limit = 100
			next := s.Split(limit)
			var parts []core.Reader
			for {
				p, err := next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if p == nil {
					break
				}
				parts = append(parts, p)
			}
			slices.Reverse(parts)
			// A row added at the end after the run has started is left alone.
			if tc.name == "dense keys" {
				exec("INSERT INTO tp_test_split VALUES (100000, 100000, NOW())")
				defer exec("DELETE FROM tp_test_split WHERE id = 100000")
				where = "id < 100000"
			}

			seen := map[int64]bool{}
			filled, largest := 0, 0
			for _, p := range parts {
				var cursor any
				rows := 0
				for {
					c, err := p.ReadChunk(ctx, cursor, limit)
					if err != nil {
						t.Fatal(err)
					}
					if c == nil {
						break
					}
					cursor = c.Cursor
					for _, row := range c.Rows {
						n := row[1].(int64)
						if seen[n] {
							t.Fatalf("row %d was read twice", n)
						}
						seen[n] = true
						rows++
					}
				}
				if rows > 0 {
					filled++
				}
				largest = max(largest, rows)
			}
			var count, sum, got int64
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(n), 0) FROM tp_test_split WHERE "+where).Scan(&count, &sum); err != nil {
				t.Fatal(err)
			}
			for n := range seen {
				got += n
			}
			if int64(len(seen)) != count || got != sum {
				t.Fatalf("read %d rows, want %d", len(seen), count)
			}
			if filled < tc.parts {
				t.Fatalf("%d of %d parts had rows, want at least %d", filled, len(parts), tc.parts)
			}
			t.Logf("%d parts, %d with rows, the largest with %d", len(parts), filled, largest)
		})
	}
}
