// Package mysql is a source for MySQL and MySQL-compatible servers.
//
// It has two ways of finding eligible rows. By default it walks the key in
// bounded windows, so a query never scans more than ScanWindow keys however
// few rows match. With OrderBy it walks a secondary index instead, reading
// only the rows that match. Rows are deleted by key in both cases.
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
)

// Config describes the table to archive from.
type Config struct {
	DSN string
	// ReplicaDSN is optional. When set, Lag reports that replica's delay.
	ReplicaDSN string
	Table      string
	// Key is a single indexed, unique, non-binary column, usually the primary key.
	Key string
	// Where is an optional SQL condition selecting the rows to archive.
	Where string
	// OrderBy is an optional indexed column to walk instead of Key. It should
	// be the column that Where filters on, such as created_at.
	OrderBy string
	// ScanWindow is how many keys one query may scan when OrderBy is empty.
	ScanWindow int
	// Deletes says that rows will be deleted. On servers that forget the
	// auto-increment counter at restart, the row with the highest key is then
	// left alone, because deleting it could cause its key to be used again.
	Deletes bool
}

// Source implements core.Source.
type Source struct {
	cfg     Config
	db      *sql.DB
	replica *sql.DB
	// keepFrom is a key from which on rows must not be touched, or nil.
	keepFrom any
	// windowEnd is the last key of the current scan window, or nil if the
	// next read has to find a new one.
	windowEnd any
}

// Open connects to the server and checks that it is reachable.
func Open(ctx context.Context, cfg Config) (*Source, error) {
	db, err := connect(ctx, cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("mysql source: %w", err)
	}
	s := &Source{cfg: cfg, db: db}
	if err := s.prepare(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("mysql source: %w", err), s.Close())
	}
	return s, nil
}

func (s *Source) prepare(ctx context.Context) error {
	var err error
	if s.cfg.ReplicaDSN != "" {
		if s.replica, err = connect(ctx, s.cfg.ReplicaDSN); err != nil {
			return fmt.Errorf("replica: %w", err)
		}
	}
	if !s.cfg.Deletes {
		return nil
	}
	var version string
	if err := s.db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return err
	}
	if !remembersAutoIncrement(version) {
		key := quote(s.cfg.Key)
		last, err := s.query(ctx, "SELECT "+key+" FROM "+quote(s.cfg.Table)+" ORDER BY "+key+" DESC LIMIT 1", nil)
		if err != nil {
			return err
		}
		if last.Len() > 0 {
			s.keepFrom = last.Rows[0][0]
		}
	}
	return nil
}

// remembersAutoIncrement reports whether the server keeps the auto-increment
// counter across restarts: MySQL since 8.0, MariaDB since 10.2.4 (treated as
// 10.3 here).
func remembersAutoIncrement(version string) bool {
	var major, minor int
	if _, err := fmt.Sscanf(version, "%d.%d", &major, &minor); err != nil {
		return false
	}
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return major > 10 || major == 10 && minor >= 3
	}
	return major >= 8
}

func connect(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func quote(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

// selectQuery builds the read for one chunk. windowEnd is ignored with OrderBy.
func (s *Source) selectQuery(cursor, windowEnd any, limit int) (string, []any, error) {
	key := quote(s.cfg.Key)
	order := key
	var conds []string
	var args []any
	if s.cfg.Where != "" {
		conds = append(conds, "("+s.cfg.Where+")")
	}
	if s.keepFrom != nil {
		conds = append(conds, key+" < ?")
		args = append(args, s.keepFrom)
	}
	if s.cfg.OrderBy != "" {
		col := quote(s.cfg.OrderBy)
		order = col + ", " + key
		if cursor != nil {
			pos, ok := cursor.([]any)
			if !ok || len(pos) != 2 {
				return "", nil, fmt.Errorf("invalid cursor %v", cursor)
			}
			// The first condition is implied by the second. It is there
			// because MySQL can turn it into an index range.
			conds = append(conds, col+" >= ?", "("+col+" > ? OR "+key+" > ?)")
			args = append(args, pos[0], pos[0], pos[1])
		}
	} else {
		if cursor != nil {
			conds = append(conds, key+" > ?")
			args = append(args, cursor)
		}
		if windowEnd != nil {
			conds = append(conds, key+" <= ?")
			args = append(args, windowEnd)
		}
	}
	q := "SELECT * FROM " + quote(s.cfg.Table)
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	return q + " ORDER BY " + order + " LIMIT ?", append(args, limit), nil
}

func (s *Source) deleteQuery(n int) string {
	q := "DELETE FROM " + quote(s.cfg.Table) + " WHERE " + quote(s.cfg.Key) +
		" IN (?" + strings.Repeat(",?", n-1) + ")"
	if s.cfg.Where != "" {
		q += " AND (" + s.cfg.Where + ")"
	}
	return q
}

// findWindow returns the key ScanWindow places after the cursor, or nil when
// fewer keys than that remain. It reads the key only, not the rows.
func (s *Source) findWindow(ctx context.Context, cursor any) (any, error) {
	key := quote(s.cfg.Key)
	q := "SELECT " + key + " FROM " + quote(s.cfg.Table)
	var args []any
	if cursor != nil {
		q += " WHERE " + key + " > ?"
		args = append(args, cursor)
	}
	q += " ORDER BY " + key + " LIMIT 1 OFFSET ?"
	args = append(args, s.cfg.ScanWindow-1)

	found, err := s.query(ctx, q, args)
	if err != nil || found.Len() == 0 {
		return nil, err
	}
	return found.Rows[0][0], nil
}

// ReadChunk implements core.Source.
func (s *Source) ReadChunk(ctx context.Context, cursor any, limit int) (*core.Chunk, error) {
	windowed := s.cfg.OrderBy == "" && s.cfg.ScanWindow > 0
	if windowed && s.windowEnd == nil {
		var err error
		if s.windowEnd, err = s.findWindow(ctx, cursor); err != nil {
			return nil, err
		}
	}
	q, args, err := s.selectQuery(cursor, s.windowEnd, limit)
	if err != nil {
		return nil, err
	}
	chunk, err := s.query(ctx, q, args)
	if err != nil {
		return nil, err
	}

	keyIdx, err := position(chunk, s.cfg.Key)
	if err != nil {
		return nil, err
	}
	for _, row := range chunk.Rows {
		chunk.Keys = append(chunk.Keys, row[keyIdx])
	}

	full := chunk.Len() == limit
	if s.windowEnd != nil && !full {
		// Everything up to the end of the window has been read.
		chunk.Cursor = s.windowEnd
		s.windowEnd = nil
		return chunk, nil
	}
	if chunk.Len() == 0 {
		return nil, nil
	}
	last := chunk.Rows[chunk.Len()-1]
	chunk.Cursor = last[keyIdx]
	if s.cfg.OrderBy != "" {
		orderIdx, err := position(chunk, s.cfg.OrderBy)
		if err != nil {
			return nil, err
		}
		chunk.Cursor = []any{last[orderIdx], last[keyIdx]}
	}
	return chunk, nil
}

// position finds a column that rows are walked by, and checks that its values
// can be compared exactly.
func position(c *core.Chunk, name string) (int, error) {
	for i, col := range c.Columns {
		if !strings.EqualFold(col.Name, name) {
			continue
		}
		if col.Kind == core.KindBytes || col.Kind == core.KindFloat {
			return 0, fmt.Errorf("column %q is binary or floating point and cannot be used as key or order_by", name)
		}
		for _, row := range c.Rows {
			if row[i] == nil {
				return 0, fmt.Errorf("column %q contains NULL and cannot be used as key or order_by", name)
			}
		}
		return i, nil
	}
	return 0, fmt.Errorf("column %q not found", name)
}

func (s *Source) query(ctx context.Context, q string, args []any) (*core.Chunk, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	chunk := &core.Chunk{Columns: make([]core.Column, len(types))}
	for i, t := range types {
		chunk.Columns[i] = core.Column{Name: t.Name(), Kind: kindOf(t.DatabaseTypeName())}
	}
	for rows.Next() {
		vals := make([]any, len(types))
		ptrs := make([]any, len(types))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		for i, col := range chunk.Columns {
			if vals[i], err = convert(vals[i], col.Kind); err != nil {
				return nil, fmt.Errorf("column %q: %w", col.Name, err)
			}
		}
		chunk.Rows = append(chunk.Rows, vals)
	}
	return chunk, rows.Err()
}

// kindOf maps the driver's type name to a portable kind. Decimals stay
// strings so that they keep their exact value.
func kindOf(dbType string) core.Kind {
	switch {
	case strings.Contains(dbType, "BLOB"), strings.Contains(dbType, "BINARY"),
		dbType == "BIT", dbType == "GEOMETRY", dbType == "VECTOR":
		return core.KindBytes
	case strings.HasPrefix(dbType, "UNSIGNED"):
		return core.KindUint
	case strings.HasSuffix(dbType, "INT"), dbType == "YEAR":
		return core.KindInt
	case dbType == "FLOAT", dbType == "DOUBLE":
		return core.KindFloat
	default:
		return core.KindString
	}
}

// convert turns a driver value into the Go type that kind promises.
func convert(v any, kind core.Kind) (any, error) {
	var text string
	switch x := v.(type) {
	case nil:
		return nil, nil
	case []byte:
		if kind == core.KindBytes {
			return x, nil
		}
		text = string(x)
	case string:
		text = x
	case int64:
		text = strconv.FormatInt(x, 10)
	case uint64:
		text = strconv.FormatUint(x, 10)
	case float32:
		text = strconv.FormatFloat(float64(x), 'g', -1, 32)
	case float64:
		text = strconv.FormatFloat(x, 'g', -1, 64)
	case time.Time:
		text = x.Format("2006-01-02 15:04:05.999999")
	default:
		return nil, fmt.Errorf("unexpected value of type %T", v)
	}
	switch kind {
	case core.KindInt:
		return strconv.ParseInt(text, 10, 64)
	case core.KindUint:
		return strconv.ParseUint(text, 10, 64)
	case core.KindFloat:
		return strconv.ParseFloat(text, 64)
	case core.KindBytes:
		return []byte(text), nil
	}
	if !utf8.ValidString(text) {
		return nil, errors.New("text is not valid UTF-8; set charset=utf8mb4 in the DSN")
	}
	return text, nil
}

// DeleteChunk implements core.Source. It re-applies the where condition, so a
// row that stopped matching since it was read is left alone. Deadlocks and
// lock timeouts are retried: the server has rolled the statement back.
func (s *Source) DeleteChunk(ctx context.Context, c *core.Chunk) (int64, error) {
	if c.Len() == 0 {
		return 0, nil
	}
	q := s.deleteQuery(c.Len())
	for attempt := 1; ; attempt++ {
		res, err := s.db.ExecContext(ctx, q, c.Keys...)
		if err == nil {
			return res.RowsAffected()
		}
		var myErr *mysql.MySQLError
		retryable := errors.As(err, &myErr) && (myErr.Number == 1213 || myErr.Number == 1205)
		if !retryable || attempt == 5 {
			return 0, err
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

// Lag implements core.Source.
func (s *Source) Lag(ctx context.Context) (time.Duration, error) {
	if s.replica == nil {
		return 0, nil
	}
	rows, err := s.replica.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		// Servers older than MySQL 8.0.22 only know the previous spelling.
		if rows, err = s.replica.QueryContext(ctx, "SHOW SLAVE STATUS"); err != nil {
			return 0, err
		}
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	if !rows.Next() {
		return 0, errors.Join(errors.New("server is not a replica"), rows.Err())
	}
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return 0, err
	}
	for i, col := range cols {
		if col != "Seconds_Behind_Source" && col != "Seconds_Behind_Master" {
			continue
		}
		if !vals[i].Valid {
			return 0, errors.New("replication is not running on the replica")
		}
		secs, err := strconv.ParseInt(vals[i].String, 10, 64)
		return time.Duration(secs) * time.Second, err
	}
	return 0, errors.New("replica status has no lag column")
}

// Close implements core.Source.
func (s *Source) Close() error {
	var err error
	if s.replica != nil {
		err = s.replica.Close()
	}
	return errors.Join(err, s.db.Close())
}
