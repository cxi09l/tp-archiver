package mysql

import (
	"context"
	"os"
	"reflect"
	"testing"
)

// TestTimestampsAreUTC checks on MySQL that the time zone of the server does
// not change TIMESTAMP values, unless the DSN asks for a time zone. It changes
// the server's time zone while it runs. See TestArchiveIntegration.
func TestTimestampsAreUTC(t *testing.T) {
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
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	var zone string
	if err := db.QueryRowContext(ctx, "SELECT @@global.time_zone").Scan(&zone); err != nil {
		t.Fatal(err)
	}
	exec("SET SESSION time_zone = '+00:00'")
	exec("DROP TABLE IF EXISTS tp_test_zone")
	exec("CREATE TABLE tp_test_zone (id INT PRIMARY KEY, at TIMESTAMP NOT NULL, local DATETIME, KEY (at))")
	defer exec("DROP TABLE tp_test_zone")
	// New York sets its clocks back between these two, so both are 01:30 there.
	exec(`INSERT INTO tp_test_zone VALUES (1, '2024-11-03 05:30:00', '2024-11-03 01:30:00'),
		(2, '2024-11-03 06:30:00', '2024-11-03 01:30:00')`)
	defer exec("SET GLOBAL time_zone = ?", zone)
	exec("SET GLOBAL time_zone = 'America/New_York'")

	for _, tc := range []struct {
		name, options string
		want          []any
	}{
		{"no options", "", []any{"2024-11-03 05:30:00", "2024-11-03 06:30:00"}},
		{"another option", "sql_mode=%27%27", []any{"2024-11-03 05:30:00", "2024-11-03 06:30:00"}},
		{"time_zone", "time_zone=%27%2B07:00%27", []any{"2024-11-03 12:30:00", "2024-11-03 13:30:00"}},
		{"time_zone, other spelling", "@@session.Time_Zone=%27%2B07:00%27", []any{"2024-11-03 12:30:00", "2024-11-03 13:30:00"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Open(ctx, Config{DSN: withOptions(dsn, tc.options), Table: "tp_test_zone", Key: "id", OrderBy: "at"})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			// One row at a time, so that the second read depends on the first value.
			var cursor any
			var got []any
			for range 3 {
				c, err := s.ReadChunk(ctx, cursor, 1)
				if err != nil {
					t.Fatal(err)
				}
				if c == nil {
					break
				}
				cursor = c.Cursor
				for _, row := range c.Rows {
					got = append(got, row[1])
					if row[2] != "2024-11-03 01:30:00" {
						t.Errorf("DATETIME changed to %v", row[2])
					}
				}
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}
