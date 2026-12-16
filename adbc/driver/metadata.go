// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/restclient"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/tableschema"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
)

func (c *connection) ListTableTypes(context.Context) ([]string, error) {
	return []string{
		odps.ManagedTable.String(),
		odps.ExternalTable.String(),
		odps.VirtualView.String(),
		odps.MaterializedView.String(),
		odps.ObjectTable.String(),
	}, nil
}

func (c *connection) GetCatalogs(_ context.Context, filter *string) ([]string, error) {
	pattern, err := driverbase.PatternToRegexp(filter)
	if err != nil {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid catalog search pattern")
	}
	project := c.service.Scope().Project
	if matchesPattern(pattern, project) {
		return []string{project}, nil
	}
	return nil, nil
}

func (c *connection) GetDBSchemasForCatalog(ctx context.Context, _ string, filter *string) ([]string, error) {
	pattern, err := driverbase.PatternToRegexp(filter)
	if err != nil {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid schema search pattern")
	}
	scope := c.service.Scope()
	var schemas []string
	for schema, err := range c.service.Schemas().List(ctx, odps.SchemaListOptions{}) {
		if err != nil {
			if scope.Schema == "" && schemaNotEnabled(err, scope.Project) {
				if matchesPattern(pattern, "") {
					return []string{""}, nil
				}
				return nil, nil
			}
			return nil, operationError("list project schemas", err, "")
		}
		if matchesPattern(pattern, schema.Name) {
			schemas = append(schemas, schema.Name)
		}
	}
	return schemas, nil
}

func schemaNotEnabled(err error, project string) bool {
	var response restclient.HttpError
	return errors.As(err, &response) && response.StatusCode == http.StatusBadRequest &&
		response.ErrorMessage != nil && response.ErrorMessage.ErrorCode == "InvalidParameter" &&
		response.ErrorMessage.Message == "Project "+project+" is not 3-tier model project."
}

func (c *connection) GetTablesForDBSchema(ctx context.Context, catalog, schema string, tableFilter, columnFilter *string, includeColumns bool) ([]driverbase.TableInfo, error) {
	columnPattern, err := driverbase.PatternToRegexp(columnFilter)
	if err != nil {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid column search pattern")
	}
	matches, err := c.listTables(ctx, catalog, schema, tableFilter)
	if err != nil {
		return nil, err
	}
	tables := make([]driverbase.TableInfo, 0, len(matches))
	for _, table := range matches {
		info := driverbase.TableInfo{TableName: table.Ref.Name, TableType: table.Type.String()}
		if includeColumns {
			metadata, err := c.service.Tables().Get(ctx, table.Ref)
			if err != nil {
				return nil, operationError("load table columns", err, "")
			}
			info.TableColumns = describeColumns(metadata.Schema, columnPattern)
		}
		tables = append(tables, info)
	}
	return tables, nil
}

func (c *connection) listTables(ctx context.Context, catalog, schema string, filter *string) ([]odps.TableSummary, error) {
	pattern, err := driverbase.PatternToRegexp(filter)
	if err != nil {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid table search pattern")
	}
	service, err := c.service.WithScope(odps.Scope{Project: catalog, Schema: schema})
	if err != nil {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid MaxCompute scope")
	}
	var matches []odps.TableSummary
	options := odps.TableListOptions{Extended: true}
	if filter != nil {
		prefix := *filter
		if end := strings.IndexAny(prefix, "%_"); end >= 0 {
			prefix = prefix[:end]
		}
		options.NamePrefix = strings.ToLower(prefix)
	}
	for table, err := range service.Tables().List(ctx, options) {
		if err != nil {
			return nil, operationError("list schema tables", err, "")
		}
		if matchesPattern(pattern, table.Ref.Name) {
			matches = append(matches, table)
		}
	}
	return matches, nil
}

func describeColumns(schema tableschema.TableSchema, pattern *regexp.Regexp) []driverbase.ColumnInfo {
	columns := slices.Concat(schema.Columns, schema.PartitionColumns)
	infos := make([]driverbase.ColumnInfo, 0, len(columns))
	for i, column := range columns {
		if !matchesPattern(pattern, column.Name) {
			continue
		}
		info := driverbase.ColumnInfo{
			ColumnName:      column.Name,
			OrdinalPosition: new(int32(i + 1)),
			XdbcTypeName:    new(column.Type.Name()),
			XdbcNullable:    new(int16(1)),
			XdbcIsNullable:  new("YES"),
		}
		if column.NotNull {
			info.XdbcNullable = new(int16(0))
			info.XdbcIsNullable = new("NO")
		}
		if column.Comment != "" {
			info.Remarks = new(column.Comment)
		}
		if column.HasDefaultValue {
			info.XdbcColumnDef = new(column.DefaultValue)
		}
		infos = append(infos, info)
	}
	return infos
}

func matchesPattern(pattern *regexp.Regexp, name string) bool {
	return pattern == nil || pattern.MatchString(name)
}

func (c *connection) GetTableSchema(ctx context.Context, catalog, dbSchema *string, tableName string) (*arrow.Schema, error) {
	project := c.service.Scope().Project
	if catalog != nil && !strings.EqualFold(*catalog, project) {
		return nil, c.ErrorHelper.Errorf(adbc.StatusNotFound, "catalog is outside the connected project")
	}
	if tableName == "" || tableName == "." || tableName == ".." || strings.ContainsAny(tableName, "/\\") {
		return nil, c.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "a valid table name is required")
	}
	var schemaName string
	if dbSchema != nil {
		schemaName = *dbSchema
	}
	table, err := c.service.Tables().Get(ctx, odps.TableRef{Project: project, Schema: schemaName, Name: tableName})
	if err != nil {
		return nil, operationError("load table schema", err, "")
	}
	schema := table.Schema
	schema.Columns = slices.Concat(schema.Columns, schema.PartitionColumns)
	arrowSchema, err := schema.ToArrowSchema()
	if err != nil {
		return nil, c.ErrorHelper.Errorf(adbc.StatusNotImplemented, "table contains a type without an Arrow mapping")
	}
	return arrowSchema, nil
}
