// Package synth generates shipment records from a seed, some of them deliberately broken.
package synth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/table"
)

var (
	carriers = []string{"carrier-a", "carrier-b", "carrier-c", "carrier-d", "carrier-e"}
	statuses = []string{"created", "in_transit", "delivered", "returned"}
	sites    = []string{"NLRTM", "DEHAM", "SGSIN", "CNSHA", "USLAX", "WH-LEEDS", "WH-LYON", "WH-DALLAS"}
	rules    = []contract.Rule{
		contract.Malformed, contract.Unexpected, contract.Missing, contract.Null,
		contract.WrongType, contract.OutOfRange, contract.NotAllowed,
	}
	firstShipment = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

// Each stream has its own constant, so that drawing faults or drift never moves the data.
const (
	dataStream  = 0x64617461
	faultStream = 0x6661756c74
	driftStream = 0x6472696674
)

// Drift is a change that no single record shows, as every value still satisfies the contract.
type Drift string

const (
	// WeightConvertedTwice takes kilograms for pounds and converts them again.
	WeightConvertedTwice Drift = "weight_converted_twice"
	// DeliveryDatesLost leaves about half of the delivered shipments without delivered_at.
	DeliveryDatesLost Drift = "delivery_dates_lost"
	// OneCarrier gives every shipment the first carrier.
	OneCarrier Drift = "one_carrier"
)

var drifts = []Drift{WeightConvertedTwice, DeliveryDatesLost, OneCarrier}

// Contract returns the contract that every fault-free shipment satisfies.
func Contract() contract.Contract {
	text := func(name string, allowed []string) contract.Column {
		// Cloned so that a caller cannot change what the generator draws from.
		return contract.Column{Name: name, Type: table.String, Allowed: slices.Clone(allowed)}
	}
	return contract.Contract{Columns: []contract.Column{
		text("shipment_id", nil),
		{Name: "order_id", Type: table.Int64, Min: new(1.0)},
		text("carrier", carriers),
		text("status", statuses),
		text("origin", sites),
		text("destination", sites),
		{Name: "weight_kg", Type: table.Float64, Min: new(0.1), Max: new(30000.0)},
		{Name: "pieces", Type: table.Int64, Min: new(1.0), Max: new(500.0)},
		{Name: "hazardous", Type: table.Bool},
		{Name: "shipped_at", Type: table.Timestamp},
		{Name: "delivered_at", Type: table.Timestamp, Nullable: true},
	}}
}

// Config says what to generate. The same Config always gives the same records.
type Config struct {
	Seed      uint64
	FaultRate float64         // share of records given one fault, 0 to 1
	Faults    []contract.Rule // which faults to inject, equally likely; empty means all seven
	Drift     Drift           // how the data as a whole changes; empty means not at all
}

// Record is one generated record.
type Record struct {
	JSON  []byte              // owned by the caller; later calls never change it
	Fault *contract.Violation // exactly what the validator must report; nil for a valid record
}

// Generator makes records, and is meant for a single goroutine.
type Generator struct {
	data, fault, drifting *rand.Rand
	drift                 Drift
	rate                  float64
	faults                []contract.Rule
	columns               []contract.Column
	targets               map[contract.Rule][]int // the columns each rule can break
	count                 uint64
	clock                 time.Time
}

// New checks the config and returns a generator at its first record.
func New(cfg Config) (*Generator, error) {
	// Written this way round so that NaN is rejected too.
	if !(cfg.FaultRate >= 0 && cfg.FaultRate <= 1) {
		return nil, fmt.Errorf("new generator: fault rate %g is not between 0 and 1", cfg.FaultRate)
	}
	for i, rule := range cfg.Faults {
		if !slices.Contains(rules, rule) {
			return nil, fmt.Errorf("new generator: unknown rule %q", rule)
		}
		if slices.Contains(cfg.Faults[:i], rule) {
			return nil, errors.New("new generator: rule " + string(rule) + " appears twice")
		}
	}
	if cfg.Drift != "" && !slices.Contains(drifts, cfg.Drift) {
		return nil, fmt.Errorf("new generator: unknown drift %q", cfg.Drift)
	}
	g := &Generator{
		data:     rand.New(rand.NewPCG(cfg.Seed, dataStream)),
		fault:    rand.New(rand.NewPCG(cfg.Seed, faultStream)),
		drifting: rand.New(rand.NewPCG(cfg.Seed, driftStream)),
		drift:    cfg.Drift,
		rate:     cfg.FaultRate,
		faults:   slices.Clone(cfg.Faults),
		columns:  Contract().Columns,
		targets:  map[contract.Rule][]int{},
		clock:    firstShipment,
	}
	if len(g.faults) == 0 {
		g.faults = rules
	}
	for i, c := range g.columns {
		if !c.Nullable {
			g.targets[contract.Missing] = append(g.targets[contract.Missing], i)
			g.targets[contract.Null] = append(g.targets[contract.Null], i)
		}
		g.targets[contract.WrongType] = append(g.targets[contract.WrongType], i)
		if c.Min != nil || c.Max != nil {
			g.targets[contract.OutOfRange] = append(g.targets[contract.OutOfRange], i)
		}
		if c.Allowed != nil {
			g.targets[contract.NotAllowed] = append(g.targets[contract.NotAllowed], i)
		}
	}
	return g, nil
}

// shipment holds the values of one valid record.
type shipment struct {
	id                                   uint64
	order, pieces                        int64
	carrier, status, origin, destination string
	weight                               float64
	hazardous                            bool
	shipped, delivered                   time.Time // delivered is zero unless the status says so
}

// Next returns the next record. There is no last one.
func (g *Generator) Next() Record {
	s := g.shipment()
	g.applyDrift(&s)
	var fault *contract.Violation
	column := -1
	// Float64 is below 1, so a rate of 1 breaks every record and 0 breaks none.
	if g.fault.Float64() < g.rate {
		fault = &contract.Violation{Rule: g.faults[g.fault.IntN(len(g.faults))]}
		if targets := g.targets[fault.Rule]; targets != nil {
			column = targets[g.fault.IntN(len(targets))]
			fault.Column = g.columns[column].Name
		}
	}

	b := append(make([]byte, 0, 384), '{')
	for i, c := range g.columns {
		if i == column && fault.Rule == contract.Missing {
			continue
		}
		if len(b) > 1 {
			b = append(b, ',')
		}
		b = append(strconv.AppendQuote(b, c.Name), ':')
		if i == column {
			b = g.appendBroken(b, c, fault.Rule)
		} else {
			b = s.appendValue(b, c.Name)
		}
	}
	if fault != nil && fault.Rule == contract.Unexpected {
		fault.Column = "note"
		b = append(b, `,"note":"leave at door"`...)
	}
	b = append(b, '}')
	if fault != nil && fault.Rule == contract.Malformed {
		// Any shorter prefix has lost the closing brace.
		b = b[:1+g.fault.IntN(len(b)-1)]
	}
	return Record{JSON: b, Fault: fault}
}

// shipment draws the next values. It uses only the data stream.
func (g *Generator) shipment() shipment {
	r := g.data
	g.count++
	g.clock = g.clock.Add(time.Duration(1+r.IntN(60)) * time.Second)
	origin := r.IntN(len(sites))
	// Skipping a random non-zero distance round the list can never land on the origin.
	destination := (origin + 1 + r.IntN(len(sites)-1)) % len(sites)
	s := shipment{
		id:          g.count,
		order:       1 + r.Int64N(1_000_000_000),
		carrier:     carriers[r.IntN(len(carriers))],
		status:      statuses[r.IntN(len(statuses))],
		origin:      sites[origin],
		destination: sites[destination],
		weight:      float64(1+r.IntN(300_000)) / 10,
		pieces:      1 + r.Int64N(500),
		hazardous:   r.IntN(20) == 0,
		shipped:     g.clock,
	}
	transit := time.Duration(1+r.IntN(30*24*3600)) * time.Second
	if s.status == "delivered" {
		s.delivered = s.shipped.Add(transit)
	}
	return s
}

// applyDrift changes the values after they are drawn, so that the data stream stays in step.
func (g *Generator) applyDrift(s *shipment) {
	switch g.drift {
	case WeightConvertedTwice:
		// The lightest weights would round to zero, which the contract rejects.
		s.weight = max(math.Round(s.weight*0.45359237*10)/10, 0.1)
	case DeliveryDatesLost:
		if !s.delivered.IsZero() && g.drifting.IntN(2) == 0 {
			s.delivered = time.Time{}
		}
	case OneCarrier:
		s.carrier = carriers[0]
	}
}

func (s *shipment) appendValue(b []byte, column string) []byte {
	switch column {
	case "shipment_id":
		b = append(b, `"SHP-`...)
		return append(strconv.AppendUint(b, s.id, 10), '"')
	case "order_id":
		return strconv.AppendInt(b, s.order, 10)
	case "carrier":
		return strconv.AppendQuote(b, s.carrier)
	case "status":
		return strconv.AppendQuote(b, s.status)
	case "origin":
		return strconv.AppendQuote(b, s.origin)
	case "destination":
		return strconv.AppendQuote(b, s.destination)
	case "weight_kg":
		return strconv.AppendFloat(b, s.weight, 'f', -1, 64)
	case "pieces":
		return strconv.AppendInt(b, s.pieces, 10)
	case "hazardous":
		return strconv.AppendBool(b, s.hazardous)
	case "shipped_at":
		return appendTime(b, s.shipped)
	case "delivered_at":
		if s.delivered.IsZero() {
			return append(b, "null"...)
		}
		return appendTime(b, s.delivered)
	}
	panic("synth: no value for column " + column)
}

func appendTime(b []byte, t time.Time) []byte {
	b = t.AppendFormat(append(b, '"'), time.RFC3339)
	return append(b, '"')
}

// appendBroken appends a value that breaks the rule for this column, and no other rule.
func (g *Generator) appendBroken(b []byte, c contract.Column, rule contract.Rule) []byte {
	switch rule {
	case contract.Null:
		return append(b, "null"...)
	case contract.NotAllowed:
		return append(b, `"unknown"`...)
	case contract.WrongType:
		switch c.Type {
		case table.String:
			return append(b, "42"...)
		case table.Int64:
			return append(b, "1.5"...)
		case table.Float64:
			return append(b, `"12.5"`...)
		case table.Bool:
			return append(b, `"true"`...)
		default:
			return append(b, `"yesterday"`...)
		}
	case contract.OutOfRange:
		above := c.Max != nil && (c.Min == nil || g.fault.IntN(2) == 0)
		if above {
			return strconv.AppendFloat(b, *c.Max+float64(1+g.fault.IntN(1000)), 'f', -1, 64)
		}
		return strconv.AppendFloat(b, *c.Min-float64(1+g.fault.IntN(1000)), 'f', -1, 64)
	}
	panic("synth: rule " + string(rule) + " does not change a value")
}

// Source hands out a fixed number of records as JSON, for ingestion.
type Source struct {
	generator *Generator
	left      int64
}

// NewSource returns a source of the first n records that cfg gives.
func NewSource(cfg Config, n int64) (*Source, error) {
	g, err := New(cfg)
	if err != nil {
		return nil, err
	}
	return &Source{generator: g, left: n}, nil
}

// Next returns the next record, or io.EOF after the last one.
func (s *Source) Next(context.Context) ([]byte, error) {
	if s.left <= 0 {
		return nil, io.EOF
	}
	s.left--
	return s.generator.Next().JSON, nil
}
