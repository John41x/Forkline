package contract

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/table"
	"pgregory.net/rapid"
)

func number(f float64) *float64 { return &f }

func TestParseRejects(t *testing.T) {
	column := func(body string) string { return `{"columns":[` + body + `]}` }
	for name, data := range map[string]string{
		"empty input":       ``,
		"not JSON":          `columns`,
		"null":              `null`,
		"array":             `[]`,
		"trailing data":     column(`{"name":"a","type":"bool"}`) + `{}`,
		"unknown field":     `{"columns":[{"name":"a","type":"bool"}],"extra":1}`,
		"unknown in column": column(`{"name":"a","type":"bool","default":true}`),
		"wrong key case":    column(`{"Name":"a","type":"bool"}`),
		"duplicate key":     column(`{"name":"a","type":"bool","type":"bool"}`),
		"escaped duplicate": column(`{"name":"a","type":"bool","n\u0061me":"b"}`),
		"invalid UTF-8":     column("{\"name\":\"a\xff\",\"type\":\"bool\"}"),
		"no columns":        column(``),
		"null column":       column(`null`),
		"empty name":        column(`{"name":"","type":"bool"}`),
		"null name":         column(`{"name":null,"type":"bool"}`),
		"same name twice":   column(`{"name":"a","type":"bool"},{"name":"a","type":"int64"}`),
		"no type":           column(`{"name":"a"}`),
		"unknown type":      column(`{"name":"a","type":"int32"}`),
		"min on string":     column(`{"name":"a","type":"string","min":1}`),
		"max on bool":       column(`{"name":"a","type":"bool","max":1}`),
		"max on time":       column(`{"name":"a","type":"timestamp","max":1}`),
		"infinite bound":    column(`{"name":"a","type":"float64","max":1e999}`),
		"bound as text":     column(`{"name":"a","type":"float64","max":"1"}`),
		"min above max":     column(`{"name":"a","type":"float64","min":2,"max":1}`),
		"fractional int":    column(`{"name":"a","type":"int64","min":1.5}`),
		"int bound 2^53":    column(`{"name":"a","type":"int64","max":9007199254740992}`),
		"int bound -2^53":   column(`{"name":"a","type":"int64","min":-9007199254740992}`),
		"allowed on int":    column(`{"name":"a","type":"int64","allowed":["1"]}`),
		"empty allowed":     column(`{"name":"a","type":"string","allowed":[]}`),
		"allowed twice":     column(`{"name":"a","type":"string","allowed":["x","y","x"]}`),
		"allowed null":      column(`{"name":"a","type":"string","allowed":[null]}`),
		"allowed number":    column(`{"name":"a","type":"string","allowed":[1]}`),
	} {
		if c, err := Parse([]byte(data)); err == nil {
			t.Errorf("%s: Parse(%s) = %+v", name, data, c)
		}
	}
}

// What JSON cannot say can still be built in Go.
func TestValidatorRejects(t *testing.T) {
	for name, c := range map[string]Contract{
		"no columns":        {},
		"name not UTF-8":    {[]Column{{Name: "a\xff", Type: table.Bool}}},
		"NaN bound":         {[]Column{{Name: "a", Type: table.Float64, Min: number(math.NaN())}}},
		"infinite bound":    {[]Column{{Name: "a", Type: table.Float64, Max: number(math.Inf(1))}}},
		"allowed not UTF-8": {[]Column{{Name: "a", Type: table.String, Allowed: []string{"\xff"}}}},
		"empty allowed":     {[]Column{{Name: "a", Type: table.String, Allowed: []string{}}}},
		"allowed on bool":   {[]Column{{Name: "a", Type: table.Bool, Allowed: []string{}}}},
	} {
		if _, err := c.Validator(); err == nil {
			t.Errorf("%s: Validator succeeded", name)
		}
	}
}

func TestParseAccepts(t *testing.T) {
	c, err := Parse([]byte(` {"columns":[
		{"name":"n","type":"int64","min":-9007199254740991,"max":9007199254740991},
		{"name":"f","type":"float64","min":1.5,"max":1.5,"nullable":true},
		{"name":"s","type":"string","allowed":[""]}]} `))
	if err != nil {
		t.Fatal(err)
	}
	want := []table.Column{
		{Name: "n", Type: table.Int64},
		{Name: "f", Type: table.Float64, Nullable: true},
		{Name: "s", Type: table.String},
	}
	if got := c.TableColumns(); !reflect.DeepEqual(got, want) {
		t.Errorf("TableColumns = %+v", got)
	}
}

// drawColumn draws a valid column with random limits.
func drawColumn(t *rapid.T, name string) Column {
	c := Column{
		Name:     name,
		Type:     rapid.SampledFrom([]table.Type{table.String, table.Int64, table.Float64, table.Bool, table.Timestamp}).Draw(t, "type"),
		Nullable: rapid.Bool().Draw(t, "nullable"),
	}
	var bounds *rapid.Generator[float64]
	switch c.Type {
	case table.Int64:
		bounds = rapid.Custom(func(t *rapid.T) float64 {
			return float64(rapid.Int64Range(-intBoundLimit+1, intBoundLimit-1).Draw(t, "bound"))
		})
	case table.Float64:
		bounds = rapid.Float64Range(-math.MaxFloat64, math.MaxFloat64)
	case table.String:
		if rapid.Bool().Draw(t, "limited") {
			c.Allowed = rapid.SliceOfNDistinct(rapid.String(), 1, 4, rapid.ID).Draw(t, "allowed")
		}
	}
	if bounds == nil {
		return c
	}
	low, high := bounds.Draw(t, "low"), bounds.Draw(t, "high")
	if low > high {
		low, high = high, low
	}
	if rapid.Bool().Draw(t, "has min") {
		c.Min = &low
	}
	if rapid.Bool().Draw(t, "has max") {
		c.Max = &high
	}
	return c
}

var nameGenerator = rapid.StringN(1, 6, -1)

func drawContract(t *rapid.T) Contract {
	names := rapid.SliceOfNDistinct(nameGenerator, 1, 6, rapid.ID).Draw(t, "names")
	var c Contract
	for _, name := range names {
		c.Columns = append(c.Columns, drawColumn(t, name))
	}
	return c
}

func TestJSONRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := drawContract(t)
		data, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Parse(data)
		if err != nil {
			t.Fatalf("Parse(%s): %v", data, err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Fatalf("Parse(%s) = %+v, want %+v", data, got, c)
		}
		if strings.Contains(string(data), `"nullable":false`) {
			t.Fatalf("false is not omitted: %s", data)
		}
	})
}
