// Package format holds the file encoders for archived chunks.
package format

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"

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
	var out bytes.Buffer
	if !e.Gzip {
		err := writeRows(&out, c)
		return out.Bytes(), err
	}
	zw := gzip.NewWriter(&out)
	if err := writeRows(zw, c); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// writeRows writes one row at a time, so that the uncompressed text of a chunk
// is never held as a whole.
func writeRows(w io.Writer, c *core.Chunk) error {
	names := make([][]byte, len(c.Columns))
	for i, col := range c.Columns {
		name, err := json.Marshal(col.Name)
		if err != nil {
			return err
		}
		names[i] = name
	}
	var line bytes.Buffer
	for n, row := range c.Rows {
		line.Reset()
		line.WriteByte('{')
		for i, name := range names {
			if i > 0 {
				line.WriteByte(',')
			}
			val, err := json.Marshal(row[i])
			if err != nil {
				return fmt.Errorf("row %d column %q: %w", n, c.Columns[i].Name, err)
			}
			line.Write(name)
			line.WriteByte(':')
			line.Write(val)
		}
		line.WriteString("}\n")
		if _, err := w.Write(line.Bytes()); err != nil {
			return err
		}
	}
	return nil
}
