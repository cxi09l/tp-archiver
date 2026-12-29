package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// open prepares a connection pool. It overrides the driver options that change
// how values arrive here, because the changed values would be archived and the
// original rows deleted.
func open(dsn string) (*sql.DB, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	// A time.Time cannot hold a zero date, nor tell a DATE from a DATETIME.
	cfg.ParseTime = false
	// Without prepared statements the server sends numbers as text, and rounds
	// a FLOAT to about six digits.
	cfg.InterpolateParams = false
	// This one renames the columns.
	cfg.ColumnsWithAlias = false
	// A TINYINT(1) can hold more than true and false.
	if err := cfg.Apply(mysql.TinyInt1IsBool(false)); err != nil {
		return nil, err
	}
	// TIMESTAMP values arrive as local time. In zones that set their clocks
	// back, two different times would look the same.
	if !setsTimeZone(cfg) {
		if err := cfg.Apply(mysql.AddParam("time_zone", "'+00:00'")); err != nil {
			return nil, err
		}
	}
	conn, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(conn), nil
}

// setsTimeZone also finds spellings such as @@session.time_zone.
func setsTimeZone(cfg *mysql.Config) bool {
	for name := range cfg.Params {
		if strings.HasSuffix(strings.ToLower(strings.Trim(name, " `")), "time_zone") {
			return true
		}
	}
	return false
}

// checkSession refuses settings that make the server change values. It asks the
// server for them, because the DSN can set them in many ways, and the server's
// own configuration can too.
func checkSession(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SHOW SESSION VARIABLES WHERE Variable_name IN ('character_set_client',
		'character_set_connection', 'character_set_results', 'sql_mode', 'transaction_isolation', 'tx_isolation')`)
	if err != nil {
		return err
	}
	defer rows.Close()
	vars := map[string]string{}
	for rows.Next() {
		var name string
		var value sql.NullString
		if err := rows.Scan(&name, &value); err != nil {
			return err
		}
		vars[strings.ToLower(name)] = strings.ToUpper(value.String)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	// The results are what is archived. The other two apply to the keys that
	// rows are deleted by.
	for _, name := range []string{"character_set_results", "character_set_client", "character_set_connection"} {
		if vars[name] != "UTF8MB4" {
			return fmt.Errorf("%s is %q, which can change text; use charset=utf8mb4 in the DSN, and no other character set or collation",
				name, strings.ToLower(vars[name]))
		}
	}
	if strings.Contains(vars["sql_mode"], "PAD_CHAR_TO_FULL_LENGTH") {
		return fmt.Errorf("sql_mode has PAD_CHAR_TO_FULL_LENGTH, which adds spaces to CHAR values; set a sql_mode without it in the DSN")
	}
	for _, name := range []string{"transaction_isolation", "tx_isolation"} { // the second is the older name
		if vars[name] == "READ-UNCOMMITTED" {
			return fmt.Errorf("%s is READ-UNCOMMITTED, which reads values that may never be committed; set another one in the DSN", name)
		}
	}
	return nil
}
