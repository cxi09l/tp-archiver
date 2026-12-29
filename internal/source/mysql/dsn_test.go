package mysql

import (
	"context"
	"os"
	"reflect"
	"strings"
	"testing"
)

func withOptions(dsn, options string) string {
	if strings.Contains(dsn, "?") {
		return dsn + "&" + options
	}
	return dsn + "?" + options
}

// TestDSNOptions checks on MySQL that no option in the DSN changes the values
// that are read: a job either gets the stored values or does not start. See
// TestArchiveIntegration.
func TestDSNOptions(t *testing.T) {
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
	for _, q := range []string{
		"DROP TABLE IF EXISTS tp_test_dsn",
		`CREATE TABLE tp_test_dsn (id INT PRIMARY KEY, note TEXT CHARACTER SET utf8mb4, day DATE,
			zero DATETIME, ratio FLOAT, code CHAR(4), flag TINYINT(1), status TEXT)`,
		// IGNORE lets the zero date in.
		"INSERT IGNORE INTO tp_test_dsn VALUES (1, 'a😀', '2024-01-02', '0000-00-00 00:00:00', 16777216, 'ab', 2, 'committed')",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	defer db.ExecContext(ctx, "DROP TABLE tp_test_dsn")
	want := []any{int64(1), "a😀", "2024-01-02", "0000-00-00 00:00:00", float64(16777216), "ab", int64(2), "committed"}

	// Another session has changed the row, but has not committed that.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE tp_test_dsn SET status = 'not committed'"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		options string
		refused string // part of the error, or empty if the job may start
	}{
		{"", ""},
		{"parseTime=true", ""},
		{"parseTime=true&loc=Asia%2FJakarta", ""},
		{"interpolateParams=true", ""},
		{"tinyInt1IsBool=true", ""},
		{"columnsWithAlias=true", ""},
		{"charset=utf8mb4", ""},
		{"charset=utf8mb4,utf8", ""},
		{"collation=utf8mb4_bin", ""},
		{"charset=utf8mb4&parseTime=true&interpolateParams=true&loc=Local", ""},
		{"sql_mode=%27ANSI_QUOTES%27", ""},

		{"charset=utf8", "character_set_"},
		{"charset=latin1", "character_set_"},
		{"collation=latin1_swedish_ci", "character_set_"},
		{"character_set_results=latin1", "character_set_results"},
		{"@@session.Character_Set_Results=latin1", "character_set_results"},
		{"character_set_results=NULL", "character_set_results"},
		{"character_set_client=latin1", "character_set_client"},
		{"character_set_connection=latin1", "character_set_connection"},
		{"sql_mode=%27PAD_CHAR_TO_FULL_LENGTH%27", "PAD_CHAR_TO_FULL_LENGTH"},
		{"transaction_isolation=%27READ-UNCOMMITTED%27", "READ-UNCOMMITTED"},
		// Without a scope, @@ sets it for the next transaction only.
		{"@@transaction_isolation=%27READ-UNCOMMITTED%27", "@@transaction_isolation"},
		{"max_sort_length=1024, @@Transaction_Isolation=%27READ-UNCOMMITTED%27", "@@transaction_isolation"},
		{"autocommit=0", "autocommit"},
	} {
		t.Run(tc.options, func(t *testing.T) {
			s, err := Open(ctx, Config{DSN: withOptions(dsn, tc.options), Table: "tp_test_dsn", Key: "id", ScanWindow: 10})
			if err != nil {
				if tc.refused == "" || !strings.Contains(err.Error(), tc.refused) {
					t.Fatalf("got error %v, want one about %q", err, tc.refused)
				}
				return
			}
			defer s.Close()
			c, err := s.ReadChunk(ctx, nil, 10)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(c.Rows[0], want) {
				t.Errorf("values changed:\ngot  %#v\nwant %#v", c.Rows[0], want)
			}
			if tc.refused != "" {
				t.Errorf("the job may start, want an error about %q", tc.refused)
			}
		})
	}
}

// TestEveryConnectionIsChecked checks on MySQL that a connection opened later
// in a run is refused when the server's settings have changed. It changes a
// global setting while it runs. See TestArchiveIntegration.
func TestEveryConnectionIsChecked(t *testing.T) {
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
	first, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	var mode string
	if err := first.QueryRowContext(ctx, "SELECT @@global.sql_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if _, err := first.ExecContext(ctx, "SET GLOBAL sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'"); err != nil {
		t.Fatal(err)
	}
	defer first.ExecContext(ctx, "SET GLOBAL sql_mode = '"+mode+"'")

	// The first connection is in use, so this needs another one.
	if err := db.PingContext(ctx); err == nil || !strings.Contains(err.Error(), "PAD_CHAR_TO_FULL_LENGTH") {
		t.Fatalf("got error %v, want one about PAD_CHAR_TO_FULL_LENGTH", err)
	}
}
