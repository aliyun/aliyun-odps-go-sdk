// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"encoding/json"

	"github.com/aliyun/aliyun-odps-go-sdk/odps/storage"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

const partitionVersion = 1

// Workers authenticate and resolve the snapshot route on their own connection.
// A descriptor contains identifiers, with no account credentials or route token.
type resultPartition struct {
	Version  int    `json:"version"`
	Project  string `json:"project"`
	Instance string `json:"instance"`
	Session  string `json:"session"`
	Task     string `json:"task,omitempty"`
}

func (st *statement) ExecutePartitions(ctx context.Context) (*arrow.Schema, adbc.Partitions, int64, error) {
	execution, err := st.beginExecution(ctx)
	if err != nil {
		return nil, adbc.Partitions{}, -1, err
	}
	defer st.finishExecution(execution)

	session, err := st.executeReadSession(execution)
	if err != nil {
		return nil, adbc.Partitions{}, -1, err
	}
	reader, err := session.OpenReaderWithAllocator(execution.ctx, &storage.RowRange{Count: 1}, st.connection.Alloc)
	if err != nil {
		return nil, adbc.Partitions{}, -1, operationError("read partition schema", err, execution.instanceID)
	}
	defer reader.Release()
	schema := reader.Schema()
	if session.RecordCount() == 0 {
		return schema, adbc.Partitions{}, -1, nil
	}

	// Keep a single partition so that consumers preserve query result order.
	snapshot := session.Descriptor()
	descriptor, err := json.Marshal(resultPartition{
		Version:  partitionVersion,
		Project:  snapshot.Job.Project,
		Instance: snapshot.Job.InstanceID,
		Session:  snapshot.ID,
		Task:     snapshot.Job.TaskName,
	})
	if err != nil {
		return nil, adbc.Partitions{}, -1, operationError("encode result partition", err, execution.instanceID)
	}
	return schema, adbc.Partitions{NumPartitions: 1, PartitionIDs: [][]byte{descriptor}}, -1, nil
}

func (c *connection) ReadPartition(ctx context.Context, data []byte) (array.RecordReader, error) {
	var partition resultPartition
	if len(data) > 4096 || json.Unmarshal(data, &partition) != nil ||
		partition.Version != partitionVersion || !safeDetail.MatchString(partition.Instance) ||
		partition.Session == "" || (partition.Task != "" && !safeDetail.MatchString(partition.Task)) {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid result partition descriptor")
	}
	if partition.Project != c.service.Scope().Project {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "result partition belongs to a different project")
	}

	timeout, _ := c.options.snapshot()
	execution := newQueryExecution(ctx, timeout)
	execution.instanceID = partition.Instance
	finish := func() { execution.cancel(nil) }
	var reader *storage.ArrowReader
	defer func() {
		if reader == nil {
			finish()
		}
	}()
	session, err := c.storage.GetInstanceReadSession(
		execution.ctx, partition.Instance, storage.Session{ID: partition.Session}, storage.InstanceReadOptions{TaskName: partition.Task},
	)
	if err != nil {
		return nil, operationError("reopen result partition", err, partition.Instance)
	}
	reader, err = session.OpenReaderWithAllocator(execution.ctx, nil, c.Alloc)
	if err != nil {
		return nil, operationError("read partition schema", err, partition.Instance)
	}
	return newResultReader(reader, execution, finish), nil
}
