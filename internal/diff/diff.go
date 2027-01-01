// Package diff compares the rows of two versions of a product.
package diff

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
)

// Config bounds what a comparison may use. The zero value is ready to use.
type Config struct {
	MemoryLimit string // a DuckDB size; "2GB" if empty. Larger comparisons continue on disk.
	SpillDir    string // where they continue; the system's temp directory if empty
}

// Result says how the second version differs from the first.
type Result struct {
	Files   FileCounts     `json:"files"`
	Columns []ColumnChange `json:"columns"` // by name; only columns that differ
	// Rows are compared as a bag: a row that occurs twice before and once after counts as one
	// removed. A changed row is one removed and one added, as contracts have no key.
	RowsRemoved int64 `json:"rows_removed"`
	RowsAdded   int64 `json:"rows_added"`
	// The first few such rows. A row that was removed several times is listed once.
	Removed []Row `json:"removed"`
	Added   []Row `json:"added"`
}

// FileCounts counts files by where they occur. The rows of shared files are never read.
type FileCounts struct {
	Shared  int `json:"shared"`
	Removed int `json:"removed"`
	Added   int `json:"added"`
}

// ColumnChange is a column whose types differ. A version has several types for one column
// when the contract changed between its files, and none when it lacks the column.
type ColumnChange struct {
	Name   string       `json:"name"`
	Before []table.Type `json:"before"`
	After  []table.Type `json:"after"`
}

// Row is one row's values, without those that are null.
type Row []Value

// Value is one value as text, since a browser would round large integers.
type Value struct {
	Column    string `json:"column"`
	Text      string `json:"text"`
	Truncated bool   `json:"truncated"`
}

// Engine compares versions, one at a time so that memory stays bounded.
type Engine struct {
	store  *store.Store
	config Config
	slot   chan struct{}
}

// New returns an engine that reads files from s.
func New(s *store.Store, cfg Config) *Engine {
	if cfg.MemoryLimit == "" {
		cfg.MemoryLimit = "2GB"
	}
	return &Engine{store: s, config: cfg, slot: make(chan struct{}, 1)}
}

// Compare says how the files in after differ from those in before.
func (e *Engine) Compare(ctx context.Context, before, after []catalog.Object) (Result, error) {
	shared, removed, added := split(before, after)
	result := Result{
		Files:   FileCounts{Shared: len(shared), Removed: len(removed), Added: len(added)},
		Columns: []ColumnChange{}, Removed: []Row{}, Added: []Row{},
	}
	if len(removed)+len(added) == 0 {
		return result, nil
	}

	release, err := e.acquire(ctx)
	if err != nil {
		return Result{}, err
	}
	defer release()
	if err := e.compare(ctx, shared, removed, added, &result); err != nil {
		// DuckDB reports an interrupted query in its own words.
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return Result{}, fmt.Errorf("compare versions: %w", err)
	}
	return result, nil
}

// acquire waits for the only slot and returns what frees it.
func (e *Engine) acquire(ctx context.Context) (func(), error) {
	select {
	case e.slot <- struct{}{}:
		return func() { <-e.slot }, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for another comparison: %w", ctx.Err())
	}
}

func (e *Engine) compare(ctx context.Context, shared, removed, added []catalog.Object, result *Result) error {
	// Footers of shared files are read too: a column is only new if no file had it before.
	sharedFiles, err := e.open(ctx, shared)
	if err != nil {
		return err
	}
	removedFiles, err := e.open(ctx, removed)
	if err != nil {
		return err
	}
	addedFiles, err := e.open(ctx, added)
	if err != nil {
		return err
	}
	result.Columns = columnChanges(sharedFiles, removedFiles, addedFiles)

	s, err := e.newSession(ctx)
	if err != nil {
		return err
	}
	defer s.close()

	// With changed files on one side only, every row in them is a difference.
	if len(removed) == 0 {
		result.RowsAdded = rowCount(added)
		result.Added, err = s.firstRows(ctx, addedFiles)
	} else if len(added) == 0 {
		result.RowsRemoved = rowCount(removed)
		result.Removed, err = s.firstRows(ctx, removedFiles)
	} else {
		err = s.compareRows(ctx, removedFiles, addedFiles, result)
	}
	if err != nil {
		return err
	}
	return s.close()
}

// dataFile is a stored file with its columns in their order in the file.
type dataFile struct {
	path    string
	columns []table.Column
}

func (e *Engine) open(ctx context.Context, objects []catalog.Object) ([]dataFile, error) {
	files := make([]dataFile, len(objects))
	for i, object := range objects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path, err := e.store.Path(object.Hash)
		if err != nil {
			return nil, err
		}
		columns, err := table.Columns(e.store, object.Hash)
		if err != nil {
			return nil, err
		}
		files[i] = dataFile{path, columns}
	}
	return files, nil
}

// split sorts files by where they occur. Each list is ordered by hash.
func split(before, after []catalog.Object) (shared, removed, added []catalog.Object) {
	old, current := byHash(before), byHash(after)
	for _, hash := range slices.Sorted(maps.Keys(old)) {
		if _, ok := current[hash]; ok {
			shared = append(shared, old[hash])
		} else {
			removed = append(removed, old[hash])
		}
	}
	for _, hash := range slices.Sorted(maps.Keys(current)) {
		if _, ok := old[hash]; !ok {
			added = append(added, current[hash])
		}
	}
	return shared, removed, added
}

func byHash(objects []catalog.Object) map[string]catalog.Object {
	m := make(map[string]catalog.Object, len(objects))
	for _, object := range objects {
		m[object.Hash] = object
	}
	return m
}

func rowCount(objects []catalog.Object) int64 {
	var n int64
	for _, object := range objects {
		n += object.RowCount
	}
	return n
}

func columnChanges(shared, removed, added []dataFile) []ColumnChange {
	before, after := columnTypes(shared, removed), columnTypes(shared, added)
	names := maps.Clone(before)
	maps.Copy(names, after)
	changes := []ColumnChange{}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if !slices.Equal(before[name], after[name]) {
			changes = append(changes, ColumnChange{name, orEmpty(before[name]), orEmpty(after[name])})
		}
	}
	return changes
}

// columnTypes lists the types each column has in these files, sorted.
func columnTypes(lists ...[]dataFile) map[string][]table.Type {
	types := map[string][]table.Type{}
	for _, files := range lists {
		for _, file := range files {
			for _, c := range file.columns {
				if i, found := slices.BinarySearch(types[c.Name], c.Type); !found {
					types[c.Name] = slices.Insert(types[c.Name], i, c.Type)
				}
			}
		}
	}
	return types
}

// orEmpty keeps null out of the JSON.
func orEmpty(types []table.Type) []table.Type {
	if types == nil {
		return []table.Type{}
	}
	return types
}

// column is what makes two values comparable: 5 as int64 is not 5 as float64.
type column struct {
	name string
	kind table.Type
}

func compareColumns(a, b column) int {
	return cmp.Or(cmp.Compare(a.name, b.name), cmp.Compare(a.kind, b.kind))
}
