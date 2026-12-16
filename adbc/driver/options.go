// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
)

const (
	optionQueryTimeout = "maxcompute.query_timeout"
	optionHintsJSON    = "maxcompute.hints_json"
	hintPrefix         = "maxcompute.hints."
)

type queryOptions struct {
	mu      sync.RWMutex
	errors  driverbase.ErrorHelper
	timeout time.Duration
	hints   map[string]string
}

// Hint maps are replaced as a unit and stay read-only once published.
func (o *queryOptions) snapshot() (time.Duration, map[string]string) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.timeout, o.hints
}

func (o *queryOptions) clone() *queryOptions {
	timeout, hints := o.snapshot()
	return &queryOptions{errors: o.errors, timeout: timeout, hints: hints}
}

func validHintName(name string) bool {
	return strings.TrimSpace(name) != "" && name != "odps.default.schema"
}

func (o *queryOptions) stringValue(key string) (string, bool) {
	timeout, hints := o.snapshot()
	if key == optionQueryTimeout {
		return timeout.String(), true
	}
	if name, ok := strings.CutPrefix(key, hintPrefix); ok {
		value, exists := hints[name]
		return value, exists
	}
	return "", false
}

func (o *queryOptions) setTimeout(timeout time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.timeout = timeout
}

func (o *queryOptions) setString(key, value string) (bool, error) {
	if key == optionQueryTimeout {
		if value = strings.TrimSpace(value); value == "" {
			o.setTimeout(0)
			return true, nil
		}
		timeout, err := time.ParseDuration(value)
		if err != nil || timeout < 0 {
			return true, o.invalidTimeout()
		}
		o.setTimeout(timeout)
		return true, nil
	}
	name, ok := strings.CutPrefix(key, hintPrefix)
	if !ok {
		return false, nil
	}
	if !validHintName(name) {
		return true, o.errors.Errorf(adbc.StatusInvalidArgument, "use a SQL flag name and set the default schema with maxcompute.schema")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	hints := make(map[string]string, len(o.hints)+1)
	maps.Copy(hints, o.hints)
	hints[name] = value
	o.hints = hints
	return true, nil
}

func (o *queryOptions) GetOptionBytes(_ context.Context, key string) ([]byte, error) {
	if key != optionHintsJSON {
		return nil, o.unknown(key, adbc.StatusNotFound)
	}
	_, hints := o.snapshot()
	if len(hints) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(hints)
}

func (o *queryOptions) SetOptionBytes(_ context.Context, key string, value []byte) error {
	if key != optionHintsJSON {
		return o.unknown(key, adbc.StatusNotImplemented)
	}
	var entries map[string]*string
	if err := json.Unmarshal(value, &entries); err != nil || entries == nil {
		return o.errors.Errorf(adbc.StatusInvalidArgument, "maxcompute.hints_json must be a JSON object of strings")
	}
	hints := make(map[string]string, len(entries))
	for name, value := range entries {
		if value == nil {
			return o.errors.Errorf(adbc.StatusInvalidArgument, "maxcompute.hints_json must contain string values")
		}
		if !validHintName(name) {
			return o.errors.Errorf(adbc.StatusInvalidArgument, "use a SQL flag name and set the default schema with maxcompute.schema")
		}
		hints[name] = *value
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.hints = hints
	return nil
}

func (o *queryOptions) GetOptionInt(_ context.Context, key string) (int64, error) {
	if key != optionQueryTimeout {
		return 0, o.unknown(key, adbc.StatusNotFound)
	}
	timeout, _ := o.snapshot()
	if timeout%time.Second != 0 {
		return 0, o.errors.Errorf(adbc.StatusInvalidArgument, "maxcompute.query_timeout has fractional seconds")
	}
	return int64(timeout / time.Second), nil
}

func (o *queryOptions) SetOptionInt(_ context.Context, key string, seconds int64) error {
	if key != optionQueryTimeout {
		return o.unknown(key, adbc.StatusNotImplemented)
	}
	if seconds < 0 || seconds > math.MaxInt64/int64(time.Second) {
		return o.invalidTimeout()
	}
	o.setTimeout(time.Duration(seconds) * time.Second)
	return nil
}

func (o *queryOptions) GetOptionDouble(_ context.Context, key string) (float64, error) {
	if key != optionQueryTimeout {
		return 0, o.unknown(key, adbc.StatusNotFound)
	}
	timeout, _ := o.snapshot()
	return timeout.Seconds(), nil
}

func (o *queryOptions) SetOptionDouble(_ context.Context, key string, seconds float64) error {
	if key != optionQueryTimeout {
		return o.unknown(key, adbc.StatusNotImplemented)
	}
	ns := math.Round(seconds * float64(time.Second))
	if math.IsNaN(ns) || seconds < 0 || ns >= float64(math.MaxInt64) || (seconds > 0 && ns == 0) {
		return o.invalidTimeout()
	}
	o.setTimeout(time.Duration(ns))
	return nil
}

func (o *queryOptions) unknown(key string, status adbc.Status) error {
	return o.errors.Errorf(status, "unknown MaxCompute option %q", key)
}

func (o *queryOptions) invalidTimeout() error {
	return o.errors.Errorf(adbc.StatusInvalidArgument, "maxcompute.query_timeout must be a nonnegative duration in range")
}

func (db *database) SetOption(ctx context.Context, key, value string) error {
	if handled, err := db.options.setString(key, value); handled {
		return err
	}
	return db.DatabaseImplBase.SetOption(ctx, key, value)
}

func (db *database) GetOptionBytes(ctx context.Context, key string) ([]byte, error) {
	return db.options.GetOptionBytes(ctx, key)
}

func (db *database) SetOptionBytes(ctx context.Context, key string, value []byte) error {
	return db.options.SetOptionBytes(ctx, key, value)
}

func (db *database) GetOptionInt(ctx context.Context, key string) (int64, error) {
	return db.options.GetOptionInt(ctx, key)
}

func (db *database) SetOptionInt(ctx context.Context, key string, value int64) error {
	return db.options.SetOptionInt(ctx, key, value)
}

func (db *database) GetOptionDouble(ctx context.Context, key string) (float64, error) {
	return db.options.GetOptionDouble(ctx, key)
}

func (db *database) SetOptionDouble(ctx context.Context, key string, value float64) error {
	return db.options.SetOptionDouble(ctx, key, value)
}

func (c *connection) SetOption(ctx context.Context, key, value string) error {
	if handled, err := c.options.setString(key, value); handled {
		return err
	}
	return c.ConnectionImplBase.SetOption(ctx, key, value)
}

func (c *connection) GetOptionBytes(ctx context.Context, key string) ([]byte, error) {
	return c.options.GetOptionBytes(ctx, key)
}

func (c *connection) SetOptionBytes(ctx context.Context, key string, value []byte) error {
	return c.options.SetOptionBytes(ctx, key, value)
}

func (c *connection) GetOptionInt(ctx context.Context, key string) (int64, error) {
	return c.options.GetOptionInt(ctx, key)
}

func (c *connection) SetOptionInt(ctx context.Context, key string, value int64) error {
	return c.options.SetOptionInt(ctx, key, value)
}

func (c *connection) GetOptionDouble(ctx context.Context, key string) (float64, error) {
	return c.options.GetOptionDouble(ctx, key)
}

func (c *connection) SetOptionDouble(ctx context.Context, key string, value float64) error {
	return c.options.SetOptionDouble(ctx, key, value)
}

func (st *statement) GetOption(ctx context.Context, key string) (string, error) {
	if value, ok := st.options.stringValue(key); ok {
		return value, nil
	}
	return st.StatementImplBase.GetOption(ctx, key)
}

func (st *statement) SetOption(ctx context.Context, key, value string) error {
	if handled, err := st.options.setString(key, value); handled {
		return err
	}
	if handled, err := st.setIngestOption(key, value); handled {
		return err
	}
	return st.StatementImplBase.SetOption(ctx, key, value)
}

func (st *statement) GetOptionBytes(ctx context.Context, key string) ([]byte, error) {
	return st.options.GetOptionBytes(ctx, key)
}

func (st *statement) SetOptionBytes(ctx context.Context, key string, value []byte) error {
	return st.options.SetOptionBytes(ctx, key, value)
}

func (st *statement) GetOptionInt(ctx context.Context, key string) (int64, error) {
	return st.options.GetOptionInt(ctx, key)
}

func (st *statement) SetOptionInt(ctx context.Context, key string, value int64) error {
	return st.options.SetOptionInt(ctx, key, value)
}

func (st *statement) GetOptionDouble(ctx context.Context, key string) (float64, error) {
	return st.options.GetOptionDouble(ctx, key)
}

func (st *statement) SetOptionDouble(ctx context.Context, key string, value float64) error {
	return st.options.SetOptionDouble(ctx, key, value)
}
