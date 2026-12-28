// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/storage"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

const optionIngestPartition = "maxcompute.ingest.partition"

var tableIdentifier = regexp.MustCompile(`^[a-zA-Z0-9_]{1,128}$`)

type ingestOptions struct {
	table     string
	mode      string
	schema    string
	partition string
}

func (st *statement) setIngestOption(key, value string) (bool, error) {
	switch key {
	case adbc.OptionKeyIngestTargetTable:
		if !tableIdentifier.MatchString(value) {
			return true, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "ingest target must be a MaxCompute table name")
		}
		st.replaceExecution(nil)
		st.query = ""
		st.ingest.table = value
	case adbc.OptionKeyIngestMode:
		switch value {
		case adbc.OptionValueIngestModeAppend:
			st.ingest.mode = value
		case adbc.OptionValueIngestModeCreate, adbc.OptionValueIngestModeCreateAppend, adbc.OptionValueIngestModeReplace:
			return true, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "ingest supports append to an existing table")
		default:
			return true, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "unknown ingest mode")
		}
	case adbc.OptionValueIngestTargetCatalog:
		if !strings.EqualFold(value, st.connection.service.Scope().Project) {
			return true, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "ingest target must be in the connected project")
		}
	case adbc.OptionValueIngestTargetDBSchema:
		if value != "" && !tableIdentifier.MatchString(value) {
			return true, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid ingest schema name")
		}
		st.ingest.schema = value
	case adbc.OptionValueIngestTemporary:
		switch value {
		case adbc.OptionValueEnabled:
			return true, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "temporary ingest targets are unavailable")
		case adbc.OptionValueDisabled:
		default:
			return true, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid temporary ingest option")
		}
	case optionIngestPartition:
		st.ingest.partition = strings.TrimSpace(value)
	default:
		return false, nil
	}
	return true, nil
}

func (st *statement) Bind(_ context.Context, batch arrow.RecordBatch) error {
	if batch == nil {
		st.replaceBinding(nil)
		return nil
	}
	reader, err := array.NewRecordReader(batch.Schema(), []arrow.RecordBatch{batch})
	if err != nil {
		return operationError("bind Arrow batch", err, "")
	}
	st.replaceBinding(reader)
	return nil
}

func (st *statement) BindStream(_ context.Context, reader array.RecordReader) error {
	if reader != nil {
		reader.Retain()
	}
	st.replaceBinding(reader)
	return nil
}

func (st *statement) replaceBinding(reader array.RecordReader) {
	if st.bound != nil {
		st.bound.Release()
	}
	st.bound = reader
}

func (st *statement) executeIngest(parent context.Context) (int64, error) {
	if st.ingest.mode != adbc.OptionValueIngestModeAppend {
		return -1, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "ingest supports append to an existing table")
	}
	reader := st.bound
	if reader == nil {
		return -1, st.ErrorHelper.Errorf(adbc.StatusInvalidState, "bind Arrow data before executing ingest")
	}
	st.bound = nil
	defer reader.Release()

	execution := st.startExecution(parent)
	defer st.finishExecution(execution)
	ctx := execution.ctx
	service := st.connection.service
	table, err := service.Tables().Get(ctx, odps.TableRef{Schema: st.ingest.schema, Name: st.ingest.table})
	if err != nil {
		return -1, operationError("load ingest table", err, "")
	}
	if table.Type != odps.ManagedTable {
		return -1, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "ingest supports managed tables")
	}
	if (len(table.Schema.PartitionColumns) > 0) != (st.ingest.partition != "") {
		return -1, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "specify a partition only for a partitioned table")
	}
	tableSchema := table.Schema
	expected, err := tableSchema.ToArrowSchema()
	if err != nil {
		return -1, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "ingest table contains a type without an Arrow mapping")
	}
	input := reader.Schema()
	if input.NumFields() != expected.NumFields() {
		return -1, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "Arrow schema must match the ingest table's data columns")
	}
	for index, field := range expected.Fields() {
		actual := input.Field(index)
		if actual.Name != field.Name || !arrow.TypeEqual(actual.Type, field.Type) {
			return -1, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "Arrow field %d must match the ingest table's column name and type", index+1)
		}
	}
	return st.writeArrowBatches(ctx, reader, expected, table.Ref)
}

func (st *statement) writeArrowBatches(ctx context.Context, reader array.RecordReader, expected *arrow.Schema, table odps.TableRef) (rows int64, failure error) {
	var upload *storage.WriteSession
	var writer *storage.WriteStream
	commitSent := false
	defer func() {
		if upload == nil || commitSent {
			return
		}
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := upload.Abort(abortCtx); err != nil {
			var result adbc.Error
			if errors.As(failure, &result) {
				result.Msg += " (staged upload abort could not be confirmed)"
				failure = result
			}
		}
	}()

	stream := storage.Stream{ID: "adbc", Version: 1}
	for reader.Next() {
		if err := ctx.Err(); err != nil {
			return -1, ingestError("write Arrow batch", err, upload)
		}
		batch := reader.RecordBatch()
		if batch.NumRows() == 0 {
			continue
		}
		for i, field := range expected.Fields() {
			if !field.Nullable && batch.Column(i).NullN() > 0 {
				return -1, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "Arrow field %d contains nulls for a non-nullable column", i+1)
			}
		}
		if upload == nil {
			var err error
			upload, err = st.connection.storage.CreateTableWriteSession(ctx, table, storage.TableWriteOptions{Partition: st.ingest.partition})
			if err != nil {
				return -1, ingestError("create upload", err, upload)
			}
			writer, err = upload.CreateStream(ctx, stream)
			if err != nil {
				return -1, ingestError("open Arrow upload stream", err, upload)
			}
			if writer.InitialOffset() != 0 {
				return -1, ingestError("open Arrow upload stream", errors.New("unexpected offset"), upload)
			}
		}
		next, err := writer.WriteBatch(ctx, rows, batch)
		if err != nil {
			return -1, ingestError("write Arrow batch", err, upload)
		}
		if next != rows+batch.NumRows() {
			return -1, ingestError("write Arrow batch", errors.New("unexpected offset"), upload)
		}
		rows = next
	}
	if err := reader.Err(); err != nil {
		return -1, ingestError("read bound Arrow data", err, upload)
	}
	if err := ctx.Err(); err != nil {
		return -1, ingestError("write Arrow batch", err, upload)
	}
	if writer == nil {
		return 0, nil
	}
	if err := writer.Close(ctx); err != nil {
		return -1, ingestError("close Arrow upload stream", err, upload)
	}
	if err := upload.CommitStreams(ctx, stream); err != nil {
		failure := ingestError("commit Arrow upload", err, upload)
		var commitError *storage.CommitError
		if errors.As(err, &commitError) {
			commitSent = true
			failure.Msg += " (commit outcome could not be confirmed)"
		}
		return -1, failure
	}
	commitSent = true
	return rows, nil
}

func ingestError(stage string, err error, upload *storage.WriteSession) adbc.Error {
	failure := operationError(stage, err, "")
	if upload != nil {
		addDetail(&failure, "maxcompute.storage_session_id", upload.Descriptor().ID)
	}
	return failure
}
