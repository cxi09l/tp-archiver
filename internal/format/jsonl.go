// Package format holds the file encoders for archived chunks.
package format

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"

	"github.com/tupora/tp-archiver/internal/core"
)

// JSONL writes one gzip-compressed or plain JSON object per row, with columns
// in table order. Binary values are base64 strings.
type JSONL struct {
	Gzip bool
}

// Ext implements core.Encoder.
func (e JSONL) Ext() string {
	if e.Gzip {
		return ".jsonl.gz"
	}
	return ".jsonl"
}

// Encode implements core.Encoder.
func (e JSONL) Encode(c *core.Chunk) ([]byte, error) {
	var buf bytes.Buffer
	for n, row := range c.Rows {
		buf.WriteByte('{')
		for i, col := range c.Columns {
			if i > 0 {
				buf.WriteByte(',')
			}
			name, err := json.Marshal(col.Name)
			if err != nil {
				return nil, err
			}
			val, err := json.Marshal(row[i])
			if err != nil {
				return nil, fmt.Errorf("row %d column %q: %w", n, col.Name, err)
			}
			buf.Write(name)
			buf.WriteByte(':')
			buf.Write(val)
		}
		buf.WriteString("}\n")
	}
	if !e.Gzip {
		return buf.Bytes(), nil
	}

	var out bytes.Buffer
	zw := gzip.NewWriter(&out)
	if _, err := zw.Write(buf.Bytes()); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
