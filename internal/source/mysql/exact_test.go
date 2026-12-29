package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
)

// The tests named TestExact check that keys and text are not changed on their
// way to the client and back. Servers differ here, so CI runs them on several.
// See TestArchiveIntegration.

// exactTable creates the table tp_test_exact and returns a function that runs
// a statement and fails the test if that fails.
func exactTable(t *testing.T, columns string) (db *sql.DB, dsn string, exec func(string, ...any)) {
	t.Helper()
	dsn = os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	db, err := connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	exec = func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("DROP TABLE IF EXISTS tp_test_exact")
	exec("CREATE TABLE tp_test_exact (" + columns + ")")
	t.Cleanup(func() { db.Exec("DROP TABLE tp_test_exact") })
	return db, dsn, exec
}

func openExact(t *testing.T, cfg Config) *Source {
	t.Helper()
	cfg.Table = "tp_test_exact"
	s, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// numbered inserts 1000 rows. The key of row n is prefix, n in four digits,
// and suffix.
func numbered(exec func(string, ...any), prefix, suffix string) {
	var rows []string
	for n := 1; n <= 1000; n++ {
		key := fmt.Sprintf("'%s%04d%s'", prefix, n, suffix)
		rows = append(rows, fmt.Sprintf("(%s, %s, %d)", key, key, n))
	}
	exec("INSERT INTO tp_test_exact (k, k2, n) VALUES " + strings.Join(rows, ","))
}

// archiveAll reads and deletes chunk by chunk, checks that each delete removes
// exactly the rows that were read, and returns all rows.
func archiveAll(t *testing.T, db *sql.DB, s *Source, limit int) [][]any {
	t.Helper()
	ctx := context.Background()
	count := func() (n int64) {
		t.Helper()
		if err := db.QueryRow("SELECT COUNT(*) FROM tp_test_exact").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	var cursor any
	var rows [][]any
	total := count()
	for range 100 {
		c, err := s.ReadChunk(ctx, cursor, limit)
		if err != nil {
			t.Fatal(err)
		}
		if c == nil {
			return rows
		}
		if _, err := s.DeleteChunk(ctx, c); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, c.Rows...)
		if left := count(); left != total-int64(len(rows)) {
			t.Fatalf("%d of %d rows are left after archiving %d", left, total, len(rows))
		}
		cursor = c.Cursor
	}
	t.Fatal("the walk does not end")
	return nil
}

func TestExactDecimalKeys(t *testing.T) {
	for _, tc := range []struct{ typ, prefix, suffix string }{
		{"DECIMAL(20,0)", "1000000000000000", ""},
		{"DECIMAL(20,0)", "-1000000000000000", ""},
		{"DECIMAL(20,0) UNSIGNED", "1000000000000000", ""},
		{"DECIMAL(30,10)", "1000000000000000", ".0000000001"},
		{"DECIMAL(65,0)", strings.Repeat("9", 61), ""},
		{"DECIMAL(65,30)", strings.Repeat("9", 31), "." + strings.Repeat("7", 30)},
		{"DECIMAL(30,30)", "0." + strings.Repeat("1", 26), ""},
	} {
		for _, walk := range []struct {
			name string
			cfg  Config
		}{
			{"key", Config{}},
			{"window", Config{ScanWindow: 300}},
			{"order_by", Config{OrderBy: "k2"}},
		} {
			t.Run(tc.typ+" "+tc.prefix[:1]+" "+walk.name, func(t *testing.T) {
				db, dsn, exec := exactTable(t, "k "+tc.typ+" PRIMARY KEY, k2 "+tc.typ+" NOT NULL, n INT, KEY (k2)")
				numbered(exec, tc.prefix, tc.suffix)
				walk.cfg.DSN, walk.cfg.Key = dsn, "k"
				if got := len(archiveAll(t, db, openExact(t, walk.cfg), 900)); got != 1000 {
					t.Fatalf("read %d rows, want 1000", got)
				}
			})
		}
	}
}

// TestExactParts reads a table in parts, with keys that need exact comparison
// and text that needs checks.
func TestExactParts(t *testing.T) {
	for _, typ := range []string{"DECIMAL(20,0)", "VARCHAR(20) CHARACTER SET gbk"} {
		for _, orderBy := range []string{"", "k2"} {
			t.Run(typ+" "+orderBy, func(t *testing.T) {
				_, dsn, exec := exactTable(t, "k "+typ+" PRIMARY KEY, k2 "+typ+" NOT NULL, n INT, note TEXT CHARACTER SET gbk, KEY (k2)")
				numbered(exec, "1000000000000000", "")
				ctx := context.Background()
				next := openExact(t, Config{DSN: dsn, Key: "k", OrderBy: orderBy, ScanWindow: 300}).Split(30)
				seen, parts := map[any]bool{}, 0
				for ; parts < 100; parts++ {
					p, err := next(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if p == nil {
						break
					}
					var cursor any
					for {
						c, err := p.ReadChunk(ctx, cursor, 30)
						if err != nil {
							t.Fatal(err)
						}
						if c == nil {
							break
						}
						cursor = c.Cursor
						for _, key := range c.Keys {
							if seen[key] {
								t.Fatalf("row %v was read twice", key)
							}
							seen[key] = true
						}
					}
				}
				if len(seen) != 1000 || parts != 4 {
					t.Fatalf("read %d rows in %d parts, want 1000 in 4", len(seen), parts)
				}
			})
		}
	}
}

// TestExactHighestKeyKept covers the comparison with keepFrom.
func TestExactHighestKeyKept(t *testing.T) {
	db, dsn, exec := exactTable(t, "k DECIMAL(20,0) PRIMARY KEY, k2 DECIMAL(20,0), n INT")
	numbered(exec, "1000000000000000", "")
	s := openExact(t, Config{DSN: dsn, Key: "k"})
	s.keepFrom = "10000000000000001000"
	if got := len(archiveAll(t, db, s, 900)); got != 999 {
		t.Fatalf("read %d rows, want 999", got)
	}
}

// TestExactKeysUseIndex checks that comparing keys exactly is still fast.
func TestExactKeysUseIndex(t *testing.T) {
	for _, typ := range []string{
		"DECIMAL(24,0)",
		"VARCHAR(24) CHARACTER SET utf8mb4",
		"VARCHAR(24) CHARACTER SET latin1",
		"VARCHAR(24) CHARACTER SET gbk",
		"VARCHAR(24) CHARACTER SET gbk COLLATE gbk_bin",
	} {
		t.Run(typ, func(t *testing.T) {
			db, dsn, exec := exactTable(t, "k "+typ+" PRIMARY KEY, k2 "+typ+" NOT NULL, n INT")
			numbered(exec, "1000000000000000", "")
			exec("ANALYZE TABLE tp_test_exact")
			s := openExact(t, Config{DSN: dsn, Key: "k"})
			explain := func(q string, args ...any) {
				t.Helper()
				rows, err := db.Query("EXPLAIN FORMAT=TRADITIONAL "+q, args...)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				cols, err := rows.Columns()
				if err != nil || !rows.Next() {
					t.Fatal("no plan", err)
				}
				vals, ptrs := make([]sql.NullString, len(cols)), make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					t.Fatal(err)
				}
				plan := map[string]string{}
				for i, c := range cols {
					plan[c] = vals[i].String
				}
				if plan["type"] != "range" || plan["key"] != "PRIMARY" {
					t.Errorf("%s\ndoes not use a range of the key: %v", q, plan)
				}
			}
			explain(s.deleteQuery(3), "10000000000000000001", "10000000000000000500", "10000000000000001000")
			q, args, err := s.selectQuery("10000000000000000990", "10000000000000000995", 10)
			if err != nil {
				t.Fatal(err)
			}
			explain(q, args...)
		})
	}
}

// TestExactAmbiguousKeys has two keys that are the same text in Unicode. The
// row that was read must be the one that is deleted, or none.
func TestExactAmbiguousKeys(t *testing.T) {
	for _, tc := range []struct{ name, first, second, orderBy string }{
		{"order_by", "0x8790", "0x81E0", "n"},
		{"order_by, reversed", "0x81E0", "0x8790", "n"},
		{"key", "0x81E0", "0x8790", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, dsn, exec := exactTable(t, "k VARCHAR(4) CHARACTER SET cp932 COLLATE cp932_bin PRIMARY KEY, n INT NOT NULL, KEY (n)")
			exec("INSERT INTO tp_test_exact VALUES (_cp932 " + tc.first + ", 1), (_cp932 " + tc.second + ", 2)")
			s := openExact(t, Config{DSN: dsn, Key: "k", OrderBy: tc.orderBy})
			ctx := context.Background()
			c, err := s.ReadChunk(ctx, nil, 1)
			if err != nil {
				t.Logf("refused: %v", err)
				return
			}
			if _, err := s.DeleteChunk(ctx, c); err != nil {
				t.Fatal(err)
			}
			var left int64
			if err := db.QueryRow("SELECT COALESCE(SUM(n), 0) FROM tp_test_exact").Scan(&left); err != nil {
				t.Fatal(err)
			}
			if read := c.Rows[0][1].(int64); left != 3-read {
				t.Fatalf("row %d was read, and the sum of the rows left is %d", read, left)
			}
		})
	}
}

// TestExactUnmappedText has text that the server cannot express in Unicode. It
// must not be archived as question marks or replacement characters.
func TestExactUnmappedText(t *testing.T) {
	for _, tc := range []struct{ charset, code string }{
		{"big5", "0xC840"},
		{"gbk", "0xA140"},
		{"cp932", "0x8540"},
		{"euckr", "0xA2E8"},
		{"cp1251", "0x98"},
		{"big5", "0xA240"},
		{"tis620", "0xA0"},
		{"tis620", "0xFF"},
		{"greek", "0xFF"},
		{"ascii", "0xE9"},
		{"ucs2", "0xD800"},
		{"utf16", "0xD800DC00"},
		{"latin1", "0x81"},
	} {
		for _, col := range []string{"note", "k"} {
			t.Run(tc.charset+" "+tc.code+" "+col, func(t *testing.T) {
				db, dsn, exec := exactTable(t, "id INT PRIMARY KEY, k VARCHAR(9) CHARACTER SET "+tc.charset+
					" NOT NULL, note TEXT CHARACTER SET "+tc.charset+", UNIQUE KEY (k)")
				exec("INSERT INTO tp_test_exact VALUES (1, 'a', 'a?'), (2, 'b', NULL)")
				if _, err := db.Exec("UPDATE tp_test_exact SET " + col + " = _" + tc.charset + " " + tc.code + " WHERE id = 2"); err != nil {
					t.Skipf("the server does not store it: %v", err)
				}
				cfg := Config{DSN: dsn, Key: "id"}
				if col == "k" {
					cfg.Key = "k"
				}
				c, err := openExact(t, cfg).ReadChunk(context.Background(), nil, 10)
				if err != nil {
					t.Logf("refused: %v", err)
					return
				}
				for _, row := range c.Rows {
					if row[0] != int64(2) {
						continue
					}
					t.Logf("archived as %q", row[1:])
					if strings.ContainsAny(fmt.Sprint(row[1:]), "?\uFFFD") {
						t.Fatal("the text was changed")
					}
				}
			})
		}
	}
}

// TestExactOrdinaryText checks that text which Unicode can express is still
// archived in every character set, as a value and as a key.
func TestExactOrdinaryText(t *testing.T) {
	for _, tc := range []struct{ collation, text string }{
		{"utf8mb4_bin", "héllo 😀"},
		{"latin1_swedish_ci", "héllo €"},
		{"latin1_bin", "héllo"},
		{"ascii_bin", "hello"},
		{"gbk_chinese_ci", "订单"},
		{"gbk_bin", "订单"},
		{"gb2312_chinese_ci", "订单"},
		{"big5_chinese_ci", "訂單"},
		{"cp932_japanese_ci", "注文"},
		{"sjis_bin", "注文"},
		{"ujis_japanese_ci", "注文"},
		{"euckr_korean_ci", "주문"},
		{"cp1251_general_ci", "заказ"},
		{"cp1251_ukrainian_ci", "заказ"},
		{"latin2_general_ci", "zamówienie"},
		{"ucs2_general_ci", "注文é"},
		{"utf16_general_ci", "注文😀"},
	} {
		charset, _, _ := strings.Cut(tc.collation, "_")
		column := " VARCHAR(20) CHARACTER SET " + charset + " COLLATE " + tc.collation
		for _, orderBy := range []string{"", "note"} {
			t.Run(tc.collation+" "+orderBy, func(t *testing.T) {
				db, dsn, exec := exactTable(t, "k"+column+" PRIMARY KEY, note"+column+" NOT NULL, nothing"+column+", KEY (note)")
				want := map[string]bool{}
				for i := range 9 {
					text := fmt.Sprintf("%d? %s ?", i, tc.text)
					want[text] = true
					exec("INSERT INTO tp_test_exact VALUES (?, ?, NULL)", text, text)
				}
				rows := archiveAll(t, db, openExact(t, Config{DSN: dsn, Key: "k", OrderBy: orderBy, ScanWindow: 4}), 2)
				for _, row := range rows {
					if row[0] != row[1] || row[2] != nil || !want[row[0].(string)] {
						t.Errorf("unexpected row %q", row)
					}
					delete(want, row[0].(string))
				}
				if len(want) > 0 || len(rows) != 9 {
					t.Errorf("read %d rows, missing %v", len(rows), want)
				}
			})
		}
	}
}

// TestExactSameCharacter checks that two codes for one character are no
// problem outside a key: the archive holds the right character.
func TestExactSameCharacter(t *testing.T) {
	db, dsn, exec := exactTable(t, "id INT PRIMARY KEY, note TEXT CHARACTER SET cp932")
	exec("INSERT INTO tp_test_exact VALUES (1, _cp932 0x87903F81E0)")
	rows := archiveAll(t, db, openExact(t, Config{DSN: dsn, Key: "id"}), 10)
	if len(rows) != 1 || rows[0][1] != "≒?≒" {
		t.Fatalf("got %q", rows)
	}
}
