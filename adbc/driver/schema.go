// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"encoding/json"
	"maps"

	"github.com/aliyun/aliyun-odps-go-sdk/internal/sqltext"
	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/storage"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
)

func (st *statement) ExecuteSchema(ctx context.Context) (*arrow.Schema, error) {
	execution, err := st.beginExecution(ctx)
	if err != nil {
		return nil, err
	}
	defer st.finishExecution(execution)

	sql, err := sqltext.SingleStatement(st.query)
	if err != nil {
		return nil, st.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "%s", err)
	}
	hints := make(map[string]string, len(execution.hints)+1)
	maps.Copy(hints, execution.hints)
	hints["odps.sql.select.output.format"] = "json"
	execution.hints = hints

	result, err := st.runSQL(execution, "EXPLAIN OUTPUT "+sql+"\n;")
	if err != nil {
		return nil, err
	}
	tasks, err := result.Inline(execution.ctx)
	if err != nil {
		return nil, operationError("read EXPLAIN OUTPUT", err, execution.instanceID)
	}
	return explainSchema(tasks, result.Ref())
}

func explainSchema(tasks []odps.TaskResult, ref odps.SQLJobRef) (*arrow.Schema, error) {
	var payload string
	for _, task := range tasks {
		if task.Name == ref.TaskName || (len(tasks) == 1 && task.Name == "") {
			payload = task.Content()
			break
		}
	}
	fail := func(status adbc.Status, message string) adbc.Error {
		failure := adbc.Error{Code: status, Msg: message}
		addDetail(&failure, "maxcompute.instance_id", ref.InstanceID)
		return failure
	}
	var output struct{ Columns []storage.ReadColumn }
	if err := json.Unmarshal([]byte(payload), &output); err != nil || output.Columns == nil {
		return nil, fail(adbc.StatusInvalidData, "MaxCompute: invalid EXPLAIN OUTPUT column metadata")
	}
	for i := range output.Columns {
		column := &output.Columns[i]
		if column.Name == "" || column.Type == "" {
			return nil, fail(adbc.StatusInvalidData, "MaxCompute: incomplete EXPLAIN OUTPUT column metadata")
		}
		// EXPLAIN OUTPUT exposes types but does not describe nullability.
		column.Nullable = true
	}
	schema, err := (storage.ReadSchema{DataColumns: output.Columns}).ArrowSchema()
	if err != nil {
		return nil, fail(adbc.StatusNotImplemented, "MaxCompute: EXPLAIN OUTPUT contains a type without an Arrow mapping")
	}
	return schema, nil
}
