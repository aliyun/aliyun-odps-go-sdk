// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/aliyun/aliyun-odps-go-sdk/odps/storage"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

var errResultInvalidated = errors.New("statement result was closed or replaced")

type queryExecution struct {
	ctx        context.Context
	cancel     context.CancelCauseFunc
	instanceID string
	hints      map[string]string
}

func newQueryExecution(parent context.Context, timeout time.Duration) *queryExecution {
	ctx, cancel := context.WithCancelCause(parent)
	if timeout <= 0 {
		return &queryExecution{ctx: ctx, cancel: cancel}
	}
	ctx, stopTimer := context.WithTimeout(ctx, timeout)
	return &queryExecution{ctx: ctx, cancel: func(cause error) {
		cancel(cause)
		stopTimer()
	}}
}

// resultReader owns the SDK reader and execution context until EOF, error, or
// release. A batch exported by the C stream keeps its own Arrow reference.
type resultReader struct {
	refs      atomic.Int64
	reader    *storage.ArrowReader
	schema    *arrow.Schema
	execution *queryExecution
	onFinish  func()
	err       error
}

var _ array.RecordReader = (*resultReader)(nil)

func newResultReader(reader *storage.ArrowReader, execution *queryExecution, onFinish func()) *resultReader {
	result := &resultReader{reader: reader, schema: reader.Schema(), execution: execution, onFinish: onFinish}
	result.refs.Store(1)
	return result
}

func (r *resultReader) Retain() { r.refs.Add(1) }

func (r *resultReader) Release() {
	if r.refs.Add(-1) == 0 {
		r.finish()
	}
}

func (r *resultReader) Schema() *arrow.Schema { return r.schema }

func (r *resultReader) RecordBatch() arrow.RecordBatch { return r.reader.RecordBatch() }

func (r *resultReader) Record() arrow.Record { return r.RecordBatch() }

func (r *resultReader) Err() error { return r.err }

func (r *resultReader) Next() bool {
	if r.reader == nil {
		return false
	}
	if err := context.Cause(r.execution.ctx); err != nil {
		r.err = operationError("read result", err, r.execution.instanceID)
		r.finish()
		return false
	}
	if r.reader.Next() {
		return true
	}
	err := r.reader.Err()
	if cause := context.Cause(r.execution.ctx); cause != nil {
		err = cause
	}
	if err != nil {
		r.err = operationError("read result", err, r.execution.instanceID)
	}
	r.finish()
	return false
}

func (r *resultReader) finish() {
	if r.reader != nil {
		r.reader.Release()
		r.reader = nil
		r.onFinish()
	}
}
