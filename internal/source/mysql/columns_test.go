package mysql

import "testing"

func TestNewColumn(t *testing.T) {
	for _, tc := range []struct{ sqlType, collation, param, charset string }{
		{"bigint unsigned", "", "?", ""},
		{"varchar(20)", "utf8mb4_0900_ai_ci", "?", ""},
		{"varchar(20)", "utf8_general_ci", "?", ""},
		{"varchar(20)", "latin1_swedish_ci", "?", ""},
		{"decimal(20,0)", "", "CAST(? AS DECIMAL(65,0))", ""},
		{"decimal(30,10) unsigned zerofill", "", "CAST(? AS DECIMAL(65,10))", ""},
		{"varchar(20)", "cp932_bin", "CONVERT(? USING cp932) COLLATE cp932_bin", "cp932"},
	} {
		c, err := newColumn("c", tc.sqlType, tc.collation)
		if err != nil || c.param != tc.param || c.charset != tc.charset {
			t.Errorf("%s %s: got %+v, %v", tc.sqlType, tc.collation, c, err)
		}
	}
	if _, err := newColumn("c", "decimal", ""); err == nil {
		t.Error("expected an error for a DECIMAL without a known scale")
	}
}

// TestFields checks that only tables with affected text get an extra column.
func TestFields(t *testing.T) {
	id := column{name: "id", param: "?"}
	note := column{name: "note", param: "?", charset: "gbk"}
	s := &Source{cfg: Config{Key: "id"}, columns: []column{id}}
	if got := s.fields("*", true); got != "*" {
		t.Errorf("got %s", got)
	}
	s.columns, s.checked = []column{id, note}, true
	if got, want := s.fields("*", true), "*, CASE WHEN "+note.changed(false)+" THEN 1 END"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := s.fields("`id`", false); got != "`id`, NULL" {
		t.Errorf("got %s", got)
	}
}
