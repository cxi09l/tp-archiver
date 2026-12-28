package format

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/tupora/tp-archiver/internal/core"
)

func sample() *core.Chunk {
	return &core.Chunk{
		Columns: []core.Column{
			{Name: "id", Kind: core.KindInt},
			{Name: "big", Kind: core.KindUint},
			{Name: "price", Kind: core.KindFloat},
			{Name: "note", Kind: core.KindString},
			{Name: "raw", Kind: core.KindBytes},
		},
		Rows: [][]any{
			{int64(1), uint64(math.MaxUint64), 1.5, "hi \"there\"", []byte{0, 255}},
			{int64(2), nil, nil, nil, nil},
		},
		Keys: []any{int64(1), int64(2)},
	}
}

func TestJSONL(t *testing.T) {
	want := `{"id":1,"big":18446744073709551615,"price":1.5,"note":"hi \"there\"","raw":"AP8="}
{"id":2,"big":null,"price":null,"note":null,"raw":null}
`
	plain, err := JSONL{}.Encode(sample())
	if err != nil || string(plain) != want {
		t.Fatalf("got %s, %v", plain, err)
	}
	zipped, err := JSONL{Gzip: true}.Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(zipped))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(zr); err != nil || string(got) != want {
		t.Fatalf("got %s, %v", got, err)
	}
}

func TestParquetRoundTrip(t *testing.T) {
	data, err := Parquet{}.Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(data),
		parquet.NewReaderProperties(memory.DefaultAllocator), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	if tbl.NumRows() != 2 || tbl.NumCols() != 5 {
		t.Fatalf("got %d rows, %d columns", tbl.NumRows(), tbl.NumCols())
	}
	big := tbl.Column(1).Data().Chunk(0).(*array.Uint64)
	if big.Value(0) != math.MaxUint64 || !big.IsNull(1) {
		t.Fatalf("unexpected uint column: %v", big)
	}
	raw := tbl.Column(4).Data().Chunk(0).(*array.Binary)
	if !bytes.Equal(raw.Value(0), []byte{0, 255}) || !raw.IsNull(1) {
		t.Fatalf("unexpected bytes column: %v", raw)
	}
}
