package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// row is one table row as Debezium sends it (numbers kept as json.Number).
type row map[string]any

// event is the part of a Debezium envelope the transform needs.
type event struct {
	Table  string
	Op     string // c, r, u, d
	LSN    int64
	Before row
	After  row
	scales map[string]int // column -> scale, only when decimals arrive as base64 bytes
}

type connectSchema struct {
	Field      string            `json:"field"`
	Name       string            `json:"name"`
	Parameters map[string]string `json:"parameters"`
	Fields     []connectSchema   `json:"fields"`
}

const decimalSchema = "org.apache.kafka.connect.data.Decimal"

func decode(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	return d.Decode(v)
}

// parseEvent accepts both the bare envelope and the {"schema","payload"} form
// that Kafka Connect's JsonConverter emits by default.
func parseEvent(value []byte) (*event, error) {
	var w struct {
		Schema  *connectSchema  `json:"schema"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := decode(value, &w); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	body := value
	if len(w.Payload) > 0 {
		body = w.Payload
	}
	var env struct {
		Op     string `json:"op"`
		Before row    `json:"before"`
		After  row    `json:"after"`
		Source struct {
			Table string `json:"table"`
			LSN   *int64 `json:"lsn"`
		} `json:"source"`
	}
	if err := decode(body, &env); err != nil {
		return nil, fmt.Errorf("invalid Debezium envelope: %w", err)
	}
	if env.Source.LSN == nil {
		return nil, fmt.Errorf("source.lsn is missing")
	}
	e := &event{Table: env.Source.Table, Op: env.Op, LSN: *env.Source.LSN,
		Before: env.Before, After: env.After, scales: map[string]int{}}
	switch e.Op {
	case "c", "r", "u":
		if e.After == nil {
			return nil, fmt.Errorf("op %q has no after image", e.Op)
		}
	case "d":
		if e.Before == nil {
			return nil, fmt.Errorf("delete has no before image (is REPLICA IDENTITY FULL set?)")
		}
	default:
		return nil, fmt.Errorf("unsupported op %q", e.Op)
	}
	if w.Schema != nil {
		for _, f := range w.Schema.Fields {
			if f.Field != "after" {
				continue
			}
			for _, c := range f.Fields {
				if c.Name == decimalSchema {
					var n int
					if _, err := fmt.Sscan(c.Parameters["scale"], &n); err != nil {
						return nil, fmt.Errorf("column %s: bad decimal scale", c.Field)
					}
					e.scales[c.Field] = n
				}
			}
		}
	}
	return e, nil
}

// reader converts columns and remembers the first error, so an event is either
// converted completely or rejected; there is never a partial write.
type reader struct {
	r      row
	scales map[string]int
	err    error
}

func (c *reader) fail(col, format string, a ...any) any {
	if c.err == nil {
		c.err = fmt.Errorf("column %s: %s", col, fmt.Sprintf(format, a...))
	}
	return nil
}

// get returns nil for SQL NULL. A column that is absent altogether means the
// source table differs from what the transform expects, which is an error.
func (c *reader) get(col string) any {
	v, ok := c.r[col]
	if !ok {
		return c.fail(col, "not in the event; source schema differs from the mapping")
	}
	return v
}

func (c *reader) int(col string) any {
	v := c.get(col)
	if v == nil {
		return nil
	}
	n, ok := v.(json.Number)
	if !ok {
		return c.fail(col, "want integer, got %T", v)
	}
	i, err := n.Int64()
	if err != nil {
		return c.fail(col, "want integer, got %s", n)
	}
	return i
}

// id is an integer that must not be NULL.
func (c *reader) id(col string) int64 {
	if i, ok := c.int(col).(int64); ok {
		return i
	}
	c.fail(col, "required value is null")
	return 0
}

func (c *reader) str(col string) any {
	v := c.get(col)
	if v == nil {
		return nil
	}
	s, ok := v.(string)
	if !ok {
		return c.fail(col, "want string, got %T", v)
	}
	return s
}

// char trims the padding of fixed-width char(n) columns.
func (c *reader) char(col string) any {
	if s, ok := c.str(col).(string); ok {
		return strings.TrimSpace(s)
	}
	return nil
}

func (c *reader) bool(col string) any {
	v := c.get(col)
	if v == nil {
		return nil
	}
	b, ok := v.(bool)
	if !ok {
		return c.fail(col, "want boolean, got %T", v)
	}
	return b
}

// time converts timestamptz. BSON dates hold milliseconds; microseconds are cut.
func (c *reader) time(col string) any {
	s, ok := c.str(col).(string)
	if !ok {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return c.fail(col, "want ISO-8601 timestamp, got %q", s)
	}
	return bson.NewDateTimeFromTime(t)
}

var plainDecimal = regexp.MustCompile(`^-?\d+(\.\d+)?$`)

func (c *reader) decimal(col string) any {
	s, ok := c.str(col).(string)
	if !ok {
		return nil
	}
	if scale, ok := c.scales[col]; ok { // decimal.handling.mode=precise
		raw, err := base64.StdEncoding.DecodeString(s)
		if err != nil || len(raw) == 0 {
			return c.fail(col, "bad base64 decimal %q", s)
		}
		n := new(big.Int).SetBytes(raw)
		if raw[0]&0x80 != 0 { // two's complement negative
			n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(raw))))
		}
		d, ok := bson.ParseDecimal128FromBigInt(n, -scale)
		if !ok {
			return c.fail(col, "decimal out of range")
		}
		return d
	}
	if !plainDecimal.MatchString(s) {
		return c.fail(col, "want decimal string, got %q (is decimal.handling.mode=string set?)", s)
	}
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		return c.fail(col, "bad decimal %q: %v", s, err)
	}
	return d
}

// doc builds a document from key/value pairs and leaves out NULLs.
func doc(kv ...any) bson.D {
	d := bson.D{}
	for i := 0; i < len(kv); i += 2 {
		if kv[i+1] != nil {
			d = append(d, bson.E{Key: kv[i].(string), Value: kv[i+1]})
		}
	}
	return d
}
