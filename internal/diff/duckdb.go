package diff

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/table"
	_ "github.com/duckdb/duckdb-go/v2" // the "duckdb" driver
)

const (
	shownRows  = 20  // of each kind of difference
	shownBytes = 200 // of each value
)

// Column names never appear in SQL. DuckDB ignores their case and cannot parse every character
// that a contract allows, so columns are addressed by position.
var sqlTypes = map[table.Type]string{
	table.String:    "VARCHAR",
	table.Int64:     "BIGINT",
	table.Float64:   "DOUBLE",
	table.Bool:      "BOOLEAN",
	table.Timestamp: "TIMESTAMPTZ",
	table.Bytes:     "BLOB",
}

// session is a private in-memory DuckDB, so that nothing outlives one comparison.
type session struct {
	db    *sql.DB
	conn  *sql.Conn
	spill string
}

func (e *Engine) newSession(ctx context.Context) (*session, error) {
	spill, err := os.MkdirTemp(e.config.SpillDir, "diff-*")
	if err != nil {
		return nil, fmt.Errorf("create spill directory: %w", err)
	}
	s := &session{spill: spill}
	if err := s.start(ctx, e.config.MemoryLimit); err != nil {
		// The first error is the one worth reporting.
		s.close()
		return nil, fmt.Errorf("start duckdb: %w", err)
	}
	return s, nil
}

func (s *session) start(ctx context.Context, memoryLimit string) error {
	var err error
	if s.db, err = sql.Open("duckdb", ""); err != nil {
		return err
	}
	// Temporary tables belong to one connection.
	if s.conn, err = s.db.Conn(ctx); err != nil {
		return err
	}
	return s.exec(ctx, "SET memory_limit = "+quote(memoryLimit)+
		"; SET temp_directory = "+quote(s.spill)+
		// Nothing may be downloaded while the server runs.
		"; SET autoinstall_known_extensions = false; SET autoload_known_extensions = false")
}

// close may be called twice, so that it can be deferred and still report its error.
func (s *session) close() error {
	var errs []error
	if s.conn != nil {
		errs = append(errs, s.conn.Close())
		s.conn = nil
	}
	if s.db != nil {
		errs = append(errs, s.db.Close())
		s.db = nil
	}
	return errors.Join(append(errs, os.RemoveAll(s.spill))...)
}

func (s *session) exec(ctx context.Context, query string) error {
	_, err := s.conn.ExecContext(ctx, query)
	return err
}

// firstRows shows the first rows of the files, opening no more of them than it needs.
func (s *session) firstRows(ctx context.Context, files []dataFile) ([]Row, error) {
	rows := []Row{}
	for _, file := range files {
		if len(rows) == shownRows {
			break
		}
		columns := columnsOf([]dataFile{file})
		more, err := s.rows(ctx, columns, fmt.Sprintf("SELECT %s FROM %s LIMIT %d",
			selectList(columns, file.columns), scan([]dataFile{file}), shownRows-len(rows)))
		if err != nil {
			return nil, fmt.Errorf("read first rows: %w", err)
		}
		rows = append(rows, more...)
	}
	return rows, nil
}

// compareRows counts every distinct row once per file version that has it: up for after, down
// for before. What does not cancel out is a difference.
func (s *session) compareRows(ctx context.Context, before, after []dataFile, result *Result) error {
	columns := columnsOf(before, after)
	parts := append(selects(columns, before, -1), selects(columns, after, 1)...)
	keys := make([]string, len(columns))
	for i := range columns {
		keys[i] = "k" + strconv.Itoa(i)
	}
	key := strings.Join(keys, ", ")
	err := s.exec(ctx, fmt.Sprintf(`
		CREATE TEMP TABLE delta AS
		SELECT %s, sum(n)::BIGINT AS n FROM (%s) GROUP BY %s HAVING sum(n) <> 0`,
		key, strings.Join(parts, " UNION ALL "), key))
	if err != nil {
		return fmt.Errorf("compare rows: %w", err)
	}

	err = s.conn.QueryRowContext(ctx, `
		SELECT coalesce(-sum(n) FILTER (n < 0), 0)::BIGINT, coalesce(sum(n) FILTER (n > 0), 0)::BIGINT
		FROM delta`).Scan(&result.RowsRemoved, &result.RowsAdded)
	if err != nil {
		return fmt.Errorf("count differences: %w", err)
	}
	// Ordered, so that the same comparison always shows the same rows.
	sample := "SELECT " + key + " FROM delta WHERE n %s 0 ORDER BY " + key + " LIMIT " + strconv.Itoa(shownRows)
	if result.Removed, err = s.rows(ctx, columns, fmt.Sprintf(sample, "<")); err != nil {
		return fmt.Errorf("read removed rows: %w", err)
	}
	if result.Added, err = s.rows(ctx, columns, fmt.Sprintf(sample, ">")); err != nil {
		return fmt.Errorf("read added rows: %w", err)
	}
	return nil
}

// columnsOf lists every column in the files, ordered by name and then type.
func columnsOf(lists ...[]dataFile) []column {
	var columns []column
	for name, types := range columnTypes(lists...) {
		for _, kind := range types {
			columns = append(columns, column{name, kind})
		}
	}
	slices.SortFunc(columns, compareColumns)
	return columns
}

// selects reads the files with one SELECT for each distinct list of columns.
func selects(columns []column, files []dataFile, n int) []string {
	var groups [][]dataFile
	for _, file := range files {
		i := slices.IndexFunc(groups, func(g []dataFile) bool { return slices.Equal(g[0].columns, file.columns) })
		if i < 0 {
			i = len(groups)
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], file)
	}
	queries := make([]string, len(groups))
	for i, group := range groups {
		queries[i] = fmt.Sprintf("SELECT %s, %d AS n FROM %s", selectList(columns, group[0].columns), n, scan(group))
	}
	return queries
}

// selectList gives columns the names k0, k1 and so on, with null for those the file lacks.
func selectList(columns []column, inFile []table.Column) string {
	items := make([]string, len(columns))
	for i, c := range columns {
		position := slices.IndexFunc(inFile, func(f table.Column) bool { return f.Name == c.name && f.Type == c.kind })
		value := "c" + strconv.Itoa(position)
		if position < 0 {
			value = "NULL::" + sqlTypes[c.kind]
		}
		items[i] = value + " AS k" + strconv.Itoa(i)
	}
	return strings.Join(items, ", ")
}

// scan reads files that have the same columns, and names those c0, c1 and so on.
func scan(files []dataFile) string {
	paths := make([]string, len(files))
	for i, file := range files {
		paths[i] = quote(file.path)
	}
	names := make([]string, len(files[0].columns))
	for i := range names {
		names[i] = "c" + strconv.Itoa(i)
	}
	// By default a directory named like x=1 would add a column.
	return fmt.Sprintf("read_parquet([%s], hive_partitioning = false, union_by_name = false) AS t(%s)",
		strings.Join(paths, ", "), strings.Join(names, ", "))
}

func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func (s *session) rows(ctx context.Context, columns []column, query string) ([]Row, error) {
	found, err := s.conn.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer found.Close()

	rows := []Row{}
	values := make([]any, len(columns))
	targets := make([]any, len(columns))
	for i := range values {
		targets[i] = &values[i]
	}
	for found.Next() {
		if err := found.Scan(targets...); err != nil {
			return nil, err
		}
		row := Row{}
		for i, value := range values {
			if value != nil {
				text, truncated := shorten(textOf(value))
				row = append(row, Value{columns[i].name, text, truncated})
			}
		}
		rows = append(rows, row)
	}
	return rows, found.Err()
}

func textOf(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	case []byte:
		return fmt.Sprintf("%x", v)
	default:
		return fmt.Sprint(v)
	}
}

func shorten(text string) (string, bool) {
	if len(text) <= shownBytes {
		return text, false
	}
	end := shownBytes
	for !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end], true
}
