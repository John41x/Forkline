package table_test

import (
	"bytes"
	"os"
	"testing"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"github.com/parquet-go/parquet-go"
)

// Byte slices are stored as they were when written, whatever they hold.
func TestBytes(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w, err := table.Create(st, []table.Column{{Name: "data", Type: table.Bytes}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()

	want := [][]byte{[]byte("plain"), {0xff, 0xfe, 0}, {}, nil, bytes.Repeat([]byte{0x80}, 2<<20)}
	for _, value := range want {
		reused := bytes.Clone(value)
		if err := w.Write([]any{reused}); err != nil {
			t.Fatal(err)
		}
		clear(reused)
	}
	if err := w.Write([]any{"text"}); err == nil {
		t.Error("a string was taken as bytes")
	}
	file, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}

	path, err := st.Path(file.Hash)
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		Data []byte `parquet:"data"`
	}
	rows, err := parquet.Read[row](bytes.NewReader(content), int64(len(content)))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(want) {
		t.Fatalf("%d rows, want %d", len(rows), len(want))
	}
	for i := range want {
		if !bytes.Equal(rows[i].Data, want[i]) {
			t.Errorf("row %d does not hold what was written", i)
		}
	}
}

// A JSON record has no way to hold raw bytes, so contracts do not offer the type.
func TestContractsRefuseBytes(t *testing.T) {
	ct := contract.Contract{Columns: []contract.Column{{Name: "data", Type: table.Bytes}}}
	if _, err := ct.Validator(); err == nil {
		t.Error("a contract with a bytes column was accepted")
	}
	if _, err := contract.Parse([]byte(`{"columns":[{"name":"data","type":"bytes"}]}`)); err == nil {
		t.Error("a contract with a bytes column was parsed")
	}
}
