package mysql

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// TestMalformedDSN checks that the error for a DSN that cannot be used explains
// the format, and repeats nothing from the DSN. It needs no server. Every part
// that must not appear is spelled FAKE.
func TestMalformedDSN(t *testing.T) {
	for _, tc := range []struct{ name, dsn string }{
		{"slash in password, no database", "root:FAKE1/FAKE2@tcp(127.0.0.1:1)"},
		{"parentheses and slash in password, no database", "root:FAKE1(FAKE2)/FAKE3@tcp(127.0.0.1:1)"},
		{"open parenthesis and slash in password, no database", "root:FAKE1(FAKE2/FAKE3@tcp(127.0.0.1:1)"},
		{"at sign and slash in password, no database", "root:FAKE1@FAKE2/FAKE3@tcp(127.0.0.1:1)"},
		{"at sign before slash in password, no database", "root:FAKE1@/FAKE2@tcp(127.0.0.1:1)"},
		{"question mark after slash in password, no database", "root:FAKE1@/FAKE2?a=FAKE3@tcp(127.0.0.1:1)"},
		{"slash in password, socket, no database", "root:FAKE1/FAKE2@unix(/FAKE3.sock)"},
		{"no database", "root:FAKE1@tcp(127.0.0.1:1)"},
		{"no host", "root:FAKE1/FAKE2"},
		{"URL", "mysql://root:FAKE1@FAKE2:3306/FAKE3"},
		{"no parentheses", "root:FAKE1@FAKE2:3306/FAKE3"},
		{"unknown network", "root:FAKE1@FAKE2(127.0.0.1:1)/FAKE3"},
		{"database name", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2%zz"},
		{"boolean option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?parseTime=FAKE3"},
		{"duration option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?timeout=FAKE3"},
		{"timeTruncate option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?timeTruncate=FAKE3"},
		{"number option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?maxAllowedPacket=FAKE3"},
		{"loc option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?loc=FAKE3"},
		{"tls option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?tls=FAKE3"},
		{"serverPubKey option", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?serverPubKey=FAKE3"},
		{"option escape", "root:FAKE1@tcp(127.0.0.1:1)/FAKE2?sql_mode=FAKE3%zz"},
	} {
		check := func(t *testing.T, err error) {
			t.Helper()
			if err == nil {
				t.Fatal("no error")
			}
			if !strings.Contains(err.Error(), "user:password@tcp(host:3306)/database") {
				t.Errorf("the error does not explain the format: %v", err)
			}
			// A caller could log a wrapped error too.
			for e := err; e != nil; e = errors.Unwrap(e) {
				for _, part := range []string{"FAKE", "root", "127.0.0.1", "%zz"} {
					if strings.Contains(e.Error(), part) {
						t.Errorf("the error repeats %q from the DSN: %v", part, e)
					}
				}
			}
		}
		t.Run(tc.name, func(t *testing.T) {
			_, err := Open(context.Background(), Config{DSN: tc.dsn})
			check(t, err)
		})
		t.Run(tc.name+", replica", func(t *testing.T) {
			// Open would need a server for the first DSN.
			s := &Source{cfg: Config{ReplicaDSN: tc.dsn}}
			err := s.prepare(context.Background())
			check(t, err)
			if !strings.HasPrefix(err.Error(), "replica: ") {
				t.Errorf("the error does not say that it is about the replica: %v", err)
			}
		})
	}
}

// TestParseDSN checks that DSNs that work are still accepted, and that awkward
// passwords arrive unchanged.
func TestParseDSN(t *testing.T) {
	for _, tc := range []struct{ dsn, password, net, addr, database string }{
		{"root:FAKE@tcp(db:3306)/shop", "FAKE", "tcp", "db:3306", "shop"},
		{"root:FAKE@tcp(db)/", "FAKE", "tcp", "db:3306", ""},
		{"root:FAKE@tcp(db:3306)/shop?timeout=5s&sql_mode=%27%27", "FAKE", "tcp", "db:3306", "shop"},
		{"root:FA/K(E)@?:x@tcp(db:3306)/shop", "FA/K(E)@?:x", "tcp", "db:3306", "shop"},
		{"root:FA/KE@tcp(db:3306)/", "FA/KE", "tcp", "db:3306", ""},
		{"root:FAKE@tcp(db:3306)/a@b", "FAKE", "tcp", "db:3306", "a@b"},
		{"root:FAKE@tcp6([::1]:3306)/shop", "FAKE", "tcp6", "[::1]:3306", "shop"},
		{"root:FAKE@unix(/run/mysqld.sock)/shop", "FAKE", "unix", "/run/mysqld.sock", "shop"},
		{"root:FAKE@/shop", "FAKE", "tcp", "127.0.0.1:3306", "shop"},
	} {
		cfg, err := parseDSN(tc.dsn)
		if err != nil {
			t.Errorf("%s: %v", tc.dsn, err)
			continue
		}
		if cfg.Passwd != tc.password || cfg.Net != tc.net || cfg.Addr != tc.addr || cfg.DBName != tc.database {
			t.Errorf("%s: got %q, %q, %q, %q", tc.dsn, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName)
		}
	}
}
