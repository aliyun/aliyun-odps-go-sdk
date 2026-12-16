// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// The connection builder exposes the core API and option methods. Add the
// optional statistics interface to the connection returned to the driver manager.
type connectionWithStatistics struct {
	driverbase.Connection
	adbc.ConnectionGetStatistics
}

func (c *connection) GetStatisticNames(context.Context) (array.RecordReader, error) {
	// The driver currently uses only the standard ADBC row-count key.
	return array.NewRecordReader(adbc.GetStatisticNamesSchema, nil)
}

func (c *connection) GetStatistics(ctx context.Context, catalog, dbSchema, tableName *string, approximate bool) (array.RecordReader, error) {
	if !approximate {
		return nil, c.ErrorHelper.Errorf(adbc.StatusNotImplemented, "exact table statistics are unavailable")
	}
	catalogs, err := c.GetCatalogs(ctx, catalog)
	if err != nil {
		return nil, err
	}
	builder := array.NewRecordBuilder(c.Alloc, adbc.GetStatisticsSchema)
	defer builder.Release()

	catalogNames := builder.Field(0).(*array.StringBuilder)
	schemaLists := builder.Field(1).(*array.ListBuilder)
	schemas := schemaLists.ValueBuilder().(*array.StructBuilder)
	schemaNames := schemas.FieldBuilder(0).(*array.StringBuilder)
	statisticLists := schemas.FieldBuilder(1).(*array.ListBuilder)
	statistics := statisticLists.ValueBuilder().(*array.StructBuilder)

	for _, project := range catalogs {
		schemaNamesForProject, err := c.GetDBSchemasForCatalog(ctx, project, dbSchema)
		if err != nil {
			return nil, err
		}
		catalogNames.Append(project)
		schemaLists.Append(true)
		for _, schema := range schemaNamesForProject {
			tables, err := c.listTables(ctx, project, schema, tableName)
			if err != nil {
				return nil, err
			}
			schemas.Append(true)
			schemaNames.Append(schema)
			statisticLists.Append(true)
			for _, table := range tables {
				if err := c.appendRowCount(ctx, table, statistics); err != nil {
					return nil, err
				}
			}
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	return array.NewRecordReader(adbc.GetStatisticsSchema, []arrow.RecordBatch{record})
}

func (c *connection) appendRowCount(ctx context.Context, table odps.TableSummary, statistics *array.StructBuilder) error {
	if table.Type != odps.ManagedTable {
		return nil
	}
	metadata, err := c.service.Tables().Get(ctx, table.Ref)
	if err != nil {
		return operationError("load table statistics", err, "")
	}
	if len(metadata.Schema.PartitionColumns) != 0 || metadata.RecordCount == nil || *metadata.RecordCount < 0 {
		return nil
	}
	statistics.Append(true)
	statistics.FieldBuilder(0).(*array.StringBuilder).Append(table.Ref.Name)
	statistics.FieldBuilder(1).(*array.StringBuilder).AppendNull()
	statistics.FieldBuilder(2).(*array.Int16Builder).Append(adbc.StatisticRowCountKey)
	value := statistics.FieldBuilder(3).(*array.DenseUnionBuilder)
	value.Append(0) // Int64 member of the standard GetStatisticsSchema.
	value.Child(0).(*array.Int64Builder).Append(*metadata.RecordCount)
	statistics.FieldBuilder(4).(*array.BooleanBuilder).Append(true)
	return nil
}
