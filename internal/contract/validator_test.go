package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"pgregory.net/rapid"
)

func quote(s string) string {
	text, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return string(text)
}

// drawValue draws a value that fits the column, as JSON and as the row should hold it.
func drawValue(t *rapid.T, c Column) (string, any) {
	switch c.Type {
	case table.String:
		s := rapid.String()
		if c.Allowed != nil {
			s = rapid.SampledFrom(c.Allowed)
		}
		v := s.Draw(t, "string")
		return quote(v), v
	case table.Int64:
		low, high := int64(math.MinInt64), int64(math.MaxInt64)
		if c.Min != nil {
			low = int64(*c.Min)
		}
		if c.Max != nil {
			high = int64(*c.Max)
		}
		v := rapid.Int64Range(low, high).Draw(t, "int")
		return strconv.FormatInt(v, 10), v
	case table.Float64:
		low, high := -math.MaxFloat64, math.MaxFloat64
		if c.Min != nil {
			low = *c.Min
		}
		if c.Max != nil {
			high = *c.Max
		}
		v := rapid.Float64Range(low, high).Draw(t, "float")
		return strconv.FormatFloat(v, 'g', -1, 64), v
	case table.Bool:
		v := rapid.Bool().Draw(t, "bool")
		return strconv.FormatBool(v), v
	default:
		// A day inside the limits, so that no zone makes the local year need five digits.
		first := time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC).Unix()
		last := time.Date(9999, 12, 30, 0, 0, 0, 0, time.UTC).Unix()
		v := time.Unix(rapid.Int64Range(first, last).Draw(t, "seconds"),
			rapid.Int64Range(0, 999_999_999).Draw(t, "nanos")).UTC()
		zone := time.FixedZone("", 60*rapid.IntRange(-23*60, 23*60).Draw(t, "offset"))
		return quote(v.In(zone).Format(time.RFC3339Nano)), v
	}
}

// drawRecord draws a fitting record as its members by column name, and the row it should give.
func drawRecord(t *rapid.T, c Contract) (map[string]string, []any) {
	members := map[string]string{}
	row := make([]any, len(c.Columns))
	for i, column := range c.Columns {
		form := "value"
		if column.Nullable {
			form = rapid.SampledFrom([]string{"value", "null", "absent"}).Draw(t, "form")
		}
		switch form {
		case "value":
			members[column.Name], row[i] = drawValue(t, column)
		case "null":
			members[column.Name] = "null"
		}
	}
	return members, row
}

// encode writes the members as an object in a random order.
func encode(t *rapid.T, members map[string]string) []byte {
	names := make([]string, 0, len(members))
	for name := range members {
		names = append(names, name)
	}
	slices.Sort(names)
	if len(names) > 1 {
		names = rapid.Permutation(names).Draw(t, "order")
	}
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = quote(name) + ": " + members[name]
	}
	return []byte(" {" + strings.Join(parts, ",\n") + "}\r\n")
}

func validator(t interface{ Fatal(...any) }, c Contract) *Validator {
	v, err := c.Validator()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestFittingRecordIsAccepted(t *testing.T) {
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rapid.Check(t, func(t *rapid.T) {
		c := drawContract(t)
		members, want := drawRecord(t, c)
		record := encode(t, members)
		original := bytes.Clone(record)

		row, violations := validator(t, c).Validate(record)
		if violations != nil {
			t.Fatalf("Validate(%s) = %v", record, violations)
		}
		if !bytes.Equal(record, original) {
			t.Fatalf("Validate changed the record to %s", record)
		}
		// The caller may reuse the record's memory.
		clear(record)
		if !reflect.DeepEqual(row, want) {
			t.Fatalf("Validate(%s) = %#v, want %#v", original, row, want)
		}
		w, err := table.Create(s, c.TableColumns())
		if err != nil {
			t.Fatal(err)
		}
		defer w.Abort()
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
	})
}

type fault struct {
	rule Rule
	json string // empty to leave the key out
}

// faults lists ways to break the column, one or more for each rule that applies to it.
func faults(c Column) []fault {
	wrong := map[table.Type][]string{
		table.String:    {`5`, `true`, `{"a":[1,{}]}`, `[]`},
		table.Int64:     {`"5"`, `1.0`, `1e3`, `9223372036854775808`, `-9223372036854775809`, `false`, `{}`},
		table.Float64:   {`"1"`, `1e999`, `-1e999`, `true`, `[[1],2]`},
		table.Bool:      {`0`, `"true"`, `{"x":null}`},
		table.Timestamp: {`5`, `"yesterday"`, `"2026-01-02"`, `"2026-01-02T03:04:05"`, `["2026-01-02T03:04:05Z"]`},
	}
	var all []fault
	for _, text := range wrong[c.Type] {
		all = append(all, fault{WrongType, text})
	}
	if !c.Nullable {
		all = append(all, fault{Missing, ""}, fault{Null, "null"})
	}
	if c.Min != nil {
		below := strconv.FormatFloat(math.Nextafter(*c.Min, math.Inf(-1)), 'g', -1, 64)
		if c.Type == table.Int64 {
			below = strconv.FormatInt(int64(*c.Min)-1, 10)
		}
		// There is no finite number below the smallest one.
		if below != "-Inf" {
			all = append(all, fault{OutOfRange, below})
		}
	}
	if c.Max != nil {
		above := strconv.FormatFloat(math.Nextafter(*c.Max, math.Inf(1)), 'g', -1, 64)
		if c.Type == table.Int64 {
			above = strconv.FormatInt(int64(*c.Max)+1, 10)
		}
		if above != "+Inf" {
			all = append(all, fault{OutOfRange, above})
		}
	}
	if c.Allowed != nil {
		// Longer than every allowed value, so it is none of them.
		all = append(all, fault{NotAllowed, quote(strings.Join(c.Allowed, "") + "x")})
	}
	return all
}

func TestEveryBrokenColumnIsReported(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := drawContract(t)
		members, _ := drawRecord(t, c)
		var want []Violation

		order := rapid.Permutation(c.Columns).Draw(t, "columns")
		for _, column := range order[:rapid.IntRange(1, len(order)).Draw(t, "broken")] {
			f := rapid.SampledFrom(faults(column)).Draw(t, "fault")
			if f.json == "" {
				delete(members, column.Name)
			} else {
				members[column.Name] = f.json
			}
			want = append(want, Violation{column.Name, f.rule})
		}
		extras := rapid.SliceOfNDistinct(nameGenerator, 0, 2, rapid.ID).Draw(t, "extras")
		for _, name := range extras {
			if !slices.ContainsFunc(c.Columns, func(column Column) bool { return column.Name == name }) {
				members[name] = rapid.SampledFrom([]string{`1`, `null`, `{"b":[]}`, `[1,2]`}).Draw(t, "extra")
				want = append(want, Violation{name, Unexpected})
			}
		}
		slices.SortFunc(want, func(a, b Violation) int { return strings.Compare(a.Column, b.Column) })

		record := encode(t, members)
		row, got := validator(t, c).Validate(record)
		if row != nil || !slices.Equal(got, want) {
			t.Fatalf("Validate(%s) = %v, %v, want %v", record, row, got, want)
		}
	})
}

func TestValues(t *testing.T) {
	at := func(year int, month time.Month, day, hour, minute, second, nanos int) time.Time {
		return time.Date(year, month, day, hour, minute, second, nanos, time.UTC)
	}
	text := Column{Type: table.String}
	whole := Column{Type: table.Int64}
	decimal := Column{Type: table.Float64}
	stamp := Column{Type: table.Timestamp}
	bounded := Column{Type: table.Int64, Min: number(-5), Max: number(10)}
	ratio := Column{Type: table.Float64, Min: number(0), Max: number(1)}
	widest := Column{Type: table.Int64, Min: number(-intBoundLimit + 1), Max: number(intBoundLimit - 1)}
	listed := Column{Type: table.String, Nullable: true, Allowed: []string{"a,b"}}
	optional := Column{Type: table.Int64, Nullable: true, Min: number(1)}

	for _, test := range []struct {
		column Column
		json   string
		want   any
		rule   Rule
	}{
		{whole, `9007199254740993`, int64(9007199254740993), ""},
		{whole, `9223372036854775807`, int64(math.MaxInt64), ""},
		{whole, `-9223372036854775808`, int64(math.MinInt64), ""},
		{whole, `9223372036854775808`, nil, WrongType},
		{whole, `-0`, int64(0), ""},
		{whole, `1.0`, nil, WrongType},
		{whole, `1e3`, nil, WrongType},
		{bounded, `-5`, int64(-5), ""},
		{bounded, `10`, int64(10), ""},
		{bounded, `-6`, nil, OutOfRange},
		{bounded, `11`, nil, OutOfRange},
		{widest, `9007199254740991`, int64(9007199254740991), ""},
		{widest, `9007199254740992`, nil, OutOfRange},
		{widest, `9007199254740993`, nil, OutOfRange},
		{widest, `-9007199254740993`, nil, OutOfRange},
		{decimal, `-0`, math.Copysign(0, -1), ""},
		{decimal, `1e3`, 1000.0, ""},
		{decimal, `1e-999`, 0.0, ""},
		{decimal, `1e999`, nil, WrongType},
		{decimal, `NaN`, nil, Malformed},
		{ratio, `0`, 0.0, ""},
		{ratio, `1`, 1.0, ""},
		{ratio, `1.0000000000000002`, nil, OutOfRange},
		{ratio, `-5e-324`, nil, OutOfRange},
		{text, `"5"`, "5", ""},
		{text, `""`, "", ""},
		{text, `"\ud83d\ude00"`, "\U0001F600", ""},
		{text, `"\ud800"`, nil, Malformed},
		{text, "\"\xff\"", nil, Malformed},
		{text, `{"a":{"b":[1,2,{"c":3}]}}`, nil, WrongType},
		{text, `[[[]]]`, nil, WrongType},
		{text, `{"a":1,"a":2}`, nil, Malformed},
		{text, `[1,]`, nil, Malformed},
		{text, `null`, nil, Null},
		{listed, `"a,b"`, "a,b", ""},
		{listed, `"a"`, nil, NotAllowed},
		{listed, `null`, nil, ""},
		{optional, `null`, nil, ""},
		{optional, `0`, nil, OutOfRange},
		{stamp, `"2026-01-02T03:04:05Z"`, at(2026, 1, 2, 3, 4, 5, 0), ""},
		{stamp, `"2026-01-02T03:04:05.123456789+01:30"`, at(2026, 1, 2, 1, 34, 5, 123456789), ""},
		{stamp, `"0001-01-01T00:00:00Z"`, at(1, 1, 1, 0, 0, 0, 0), ""},
		{stamp, `"9999-12-31T23:59:59Z"`, at(9999, 12, 31, 23, 59, 59, 0), ""},
		{stamp, `"0000-12-31T23:59:59Z"`, nil, WrongType},
		{stamp, `"0001-01-01T00:00:00+00:01"`, nil, WrongType},
		{stamp, `"9999-12-31T23:59:59-00:01"`, nil, WrongType},
		{stamp, `"10000-01-01T00:00:00Z"`, nil, WrongType},
		{stamp, `"2026-02-30T00:00:00Z"`, nil, WrongType},
		{stamp, `"2026-01-02 03:04:05Z"`, nil, WrongType},
		{stamp, `"2026-01-02T3:04:05Z"`, nil, WrongType},
		{stamp, `"2026-01-02T03:04:05,5Z"`, nil, WrongType},
		{stamp, `"2026-01-02T03:04:05+99:00"`, nil, WrongType},
	} {
		test.column.Name = "v"
		record := `{"v":` + test.json + `}`
		row, violations := validator(t, Contract{Columns: []Column{test.column}}).Validate([]byte(record))
		var wantRow []any
		var want []Violation
		switch test.rule {
		case "":
			wantRow = []any{test.want}
		case Malformed:
			want = []Violation{{"", Malformed}}
		default:
			want = []Violation{{"v", test.rule}}
		}
		// Printed, so that -0 differs from 0.
		if fmt.Sprintf("%#v", row) != fmt.Sprintf("%#v", wantRow) || !slices.Equal(violations, want) {
			t.Errorf("%s %s = %#v, %v, want %#v, %v", test.column.Type, record, row, violations, wantRow, want)
		}
	}
}

func TestRecords(t *testing.T) {
	v := validator(t, Contract{Columns: []Column{
		{Name: "b", Type: table.Int64},
		{Name: "a", Type: table.Int64, Nullable: true},
	}})
	malformed := []Violation{{"", Malformed}}
	for record, want := range map[string][]Violation{
		``:                               malformed,
		`   `:                            malformed,
		`null`:                           malformed,
		`1`:                              malformed,
		`"{}"`:                           malformed,
		`[]`:                             malformed,
		`[{"b":1}]`:                      malformed,
		`{`:                              malformed,
		`{"b":1`:                         malformed,
		`{"b":}`:                         malformed,
		`{"b":1,}`:                       malformed,
		`{b:1}`:                          malformed,
		`{"b":1}{"b":2}`:                 malformed,
		`{"b":1} x`:                      malformed,
		`{"b":1}}`:                       malformed,
		`{"b":1},`:                       malformed,
		"{\"b\":1}\x00":                  malformed,
		`{"b":1,"b":1}`:                  malformed,
		`{"b":1,"\u0062":2}`:             malformed,
		`{"a":1,"\u0061":2,"b":1}`:       malformed,
		`{"x":1,"x":2,"b":1}`:            malformed,
		`{"x":{"y":1,"y":2},"b":1}`:      malformed,
		`{"b":"wrong","zz":1,"b":2}`:     malformed,
		`{"b":"wrong"} trailing`:         malformed,
		"{\"b\":1,\"x\xff\":1}":          malformed,
		`{}`:                             {{"b", Missing}},
		`{"a":null}`:                     {{"b", Missing}},
		`{"b":null}`:                     {{"b", Null}},
		`{"b":1,"":2}`:                   {{"", Unexpected}},
		`{"B":1}`:                        {{"B", Unexpected}, {"b", Missing}},
		`{"z":{"b":1},"a":"1","b":true}`: {{"a", WrongType}, {"b", WrongType}, {"z", Unexpected}},
	} {
		row, got := v.Validate([]byte(record))
		if row != nil || !slices.Equal(got, want) {
			t.Errorf("Validate(%q) = %v, %v, want %v", record, row, got, want)
		}
	}
	// Values come in the order of the contract, not of the record.
	row, violations := v.Validate([]byte(`{"a":1,"\u0062":2}`))
	if violations != nil || !slices.Equal(row, []any{int64(2), int64(1)}) {
		t.Errorf("row = %v, %v", row, violations)
	}
}

func TestValidatorKeepsItsOwnCopy(t *testing.T) {
	c := Contract{Columns: []Column{
		{Name: "n", Type: table.Int64, Min: number(1), Max: number(2)},
		{Name: "s", Type: table.String, Allowed: []string{"x"}},
	}}
	v := validator(t, c)
	*c.Columns[0].Min, *c.Columns[0].Max = 100, 200
	c.Columns[1].Allowed[0] = "y"
	c.Columns[0] = Column{Name: "other", Type: table.Bool}

	if _, violations := v.Validate([]byte(`{"n":1,"s":"x"}`)); violations != nil {
		t.Errorf("violations %v after the contract changed", violations)
	}
}

func TestSharedValidator(t *testing.T) {
	v := validator(t, shipments())
	var wait sync.WaitGroup
	for worker := range 8 {
		wait.Go(func() {
			for i := range 500 {
				id := int64(worker*1000 + i)
				record := shipment(id)
				row, violations := v.Validate(record)
				clear(record)
				if violations != nil || row[0] != id || row[1] != fmt.Sprint("order-", id) {
					t.Errorf("record %d gave %v, %v", id, row, violations)
					return
				}
			}
		})
	}
	wait.Wait()
}

func shipments() Contract {
	return Contract{Columns: []Column{
		{Name: "id", Type: table.Int64, Min: number(0)},
		{Name: "order", Type: table.String},
		{Name: "status", Type: table.String, Allowed: []string{"packed", "shipped", "delivered"}},
		{Name: "carrier", Type: table.String, Nullable: true},
		{Name: "weight_kg", Type: table.Float64, Min: number(0), Max: number(1000)},
		{Name: "items", Type: table.Int64, Min: number(1)},
		{Name: "express", Type: table.Bool},
		{Name: "shipped_at", Type: table.Timestamp},
	}}
}

func shipment(id int64) []byte {
	return fmt.Appendf(nil, `{"id":%d,"order":"order-%d","status":"shipped","carrier":"Northwind",`+
		`"weight_kg":12.75,"items":3,"express":false,"shipped_at":"2026-03-04T05:06:07.5Z"}`, id, id)
}

func FuzzValidate(f *testing.F) {
	v := validator(f, shipments())
	f.Add(shipment(1))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"id":1.5,"order":null,"x":[{"y":1e999}]}`))
	f.Add([]byte(`{"id":1,"\u0069d":2}`))
	f.Add([]byte("{\"order\":\"\xff\"} {"))

	f.Fuzz(func(t *testing.T, record []byte) {
		row, violations := v.Validate(record)
		if (row == nil) == (violations == nil) {
			t.Fatalf("Validate(%q) = %v, %v", record, row, violations)
		}
		var object map[string]any
		if row != nil {
			if err := json.Unmarshal(record, &object); err != nil {
				t.Fatalf("accepted %q: %v", record, err)
			}
		}
	})
}

func BenchmarkValidate(b *testing.B) {
	v := validator(b, shipments())
	record := shipment(123456)
	b.SetBytes(int64(len(record)))
	b.ReportAllocs()
	for b.Loop() {
		if _, violations := v.Validate(record); violations != nil {
			b.Fatal(violations)
		}
	}
}
