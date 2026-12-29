package mysql

import (
	"errors"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// errDSN replaces the driver's own errors, which repeat parts of the DSN. When
// the DSN is malformed, any part of it can be the password.
var errDSN = errors.New("invalid DSN: want user:password@tcp(host:3306)/database?option=value; " +
	"the / after the address is needed even without a database, " +
	"and the database and option values must be valid and URL-encoded; " +
	"no details are shown because they could contain the password")

// parseDSN is mysql.ParseDSN with errors that are safe to log.
func parseDSN(dsn string) (*mysql.Config, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, errDSN
	}
	// The driver splits the DSN at its last slash. If that slash is in the
	// password, it can take parts of the password for the network or for the
	// database, and connecting then fails with an error that shows them.
	switch cfg.Net {
	case "tcp", "tcp4", "tcp6", "unix":
	default:
		return nil, errDSN
	}
	rest := dsn[strings.LastIndexByte(dsn, '/')+1:]
	for _, address := range []string{"@tcp(", "@tcp4(", "@tcp6(", "@unix("} {
		if strings.Contains(rest, address) {
			return nil, errDSN
		}
	}
	return cfg, nil
}
