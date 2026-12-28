// Licensed under the Apache License, Version 2.0.

// Package driver implements the MaxCompute ADBC driver.
package driver

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/account"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/options"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/restclient"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/storage"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"go.opentelemetry.io/otel/trace/noop"
)

var driverVersion = "0.1.0-dev"

// NewDriver initializes a driver with the allocator used for Arrow results.
func NewDriver(alloc memory.Allocator) driverbase.Driver {
	info := driverbase.DefaultDriverInfo("MaxCompute")
	info.MustRegister(map[adbc.InfoCode]any{
		adbc.InfoDriverVersion: driverVersion,
		adbc.InfoVendorVersion: "unknown",
	})
	return driverbase.NewDriver(&maxComputeDriver{
		DriverImplBase: driverbase.NewDriverImplBase(info, alloc),
	})
}

type maxComputeDriver struct {
	driverbase.DriverImplBase
}

func (d *maxComputeDriver) NewDatabaseWithContext(_ context.Context, options map[string]string) (adbc.DatabaseWithContext, error) {
	if uri, ok := options[adbc.OptionKeyURI]; ok {
		var err error
		options, err = withURI(options, uri)
		if err != nil {
			return nil, d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "%s", err)
		}
	}
	endpoint := strings.TrimSpace(options["maxcompute.endpoint"])
	if !validEndpoint(endpoint) {
		return nil, d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "maxcompute.endpoint must be an HTTP or HTTPS service URL without credentials")
	}
	project := strings.TrimSpace(options["maxcompute.project"])
	if project == "" {
		return nil, d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "maxcompute.project is required")
	}
	tunnelEndpoint := strings.TrimSpace(options["maxcompute.tunnel_endpoint"])
	if tunnelEndpoint != "" && !validEndpoint(tunnelEndpoint) {
		return nil, d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "maxcompute.tunnel_endpoint must be an HTTP or HTTPS Tunnel URL without credentials")
	}
	var queryTimeout time.Duration
	if value := strings.TrimSpace(options[optionQueryTimeout]); value != "" {
		var err error
		queryTimeout, err = time.ParseDuration(value)
		if err != nil || queryTimeout < 0 {
			return nil, d.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "maxcompute.query_timeout must be a nonnegative duration")
		}
	}
	hints := make(map[string]string)
	for key, value := range options {
		if name, ok := strings.CutPrefix(key, hintPrefix); ok {
			if !validHintName(name) {
				return nil, d.ErrorHelper.Errorf(adbc.StatusInvalidArgument,
					"use a SQL flag name after maxcompute.hints. and set the default schema with maxcompute.schema")
			}
			hints[name] = value
		}
	}
	base := driverbase.DatabaseImplBase{
		Alloc:       d.Alloc,
		ErrorHelper: d.ErrorHelper,
		DriverInfo:  d.DriverInfo,
		Logger:      d.Logger,
		Tracer:      noop.NewTracerProvider().Tracer("maxcompute.adbc"),
	}
	return driverbase.NewDatabase(&database{
		DatabaseImplBase: base,
		endpoint:         endpoint,
		project:          project,
		schema:           strings.TrimSpace(options["maxcompute.schema"]),
		tunnelEndpoint:   tunnelEndpoint,
		storageQuota:     strings.TrimSpace(options["maxcompute.storage_quota"]),
		options:          &queryOptions{errors: d.ErrorHelper, timeout: queryTimeout, hints: hints},
	}), nil
}

func validEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Hostname() != "" &&
		u.User == nil && !u.ForceQuery && u.RawQuery == "" && !strings.Contains(endpoint, "#")
}

type database struct {
	driverbase.DatabaseImplBase
	endpoint       string
	project        string
	schema         string
	tunnelEndpoint string
	storageQuota   string
	options        *queryOptions
}

func (db *database) GetOption(ctx context.Context, key string) (string, error) {
	switch key {
	case "maxcompute.endpoint":
		return db.endpoint, nil
	case "maxcompute.project":
		return db.project, nil
	case "maxcompute.schema":
		return db.schema, nil
	case "maxcompute.tunnel_endpoint":
		return db.tunnelEndpoint, nil
	case "maxcompute.storage_quota":
		return db.storageQuota, nil
	}
	if value, ok := db.options.stringValue(key); ok {
		return value, nil
	}
	return db.DatabaseImplBase.GetOption(ctx, key)
}

func (db *database) Open(ctx context.Context) (adbc.ConnectionWithContext, error) {
	credentials := account.AccountFromEnv()
	if credentials == nil {
		return nil, db.ErrorHelper.Errorf(adbc.StatusUnauthenticated, "MaxCompute credentials are required")
	}
	service, err := odps.NewClient(credentials, odps.ClientOptions{
		Endpoint: db.endpoint,
		Project:  db.project,
		Schema:   db.schema,
	})
	if err != nil {
		return nil, db.ErrorHelper.Errorf(adbc.StatusInvalidArgument, "invalid MaxCompute endpoint or scope")
	}
	storageClient, err := storage.Open(ctx, service, storage.ClientOptions{
		TunnelEndpoint: db.tunnelEndpoint,
		QuotaName:      db.storageQuota,
	})
	if err != nil {
		service.CloseIdleConnections()
		return nil, operationError("open Storage connection", err, "")
	}
	c := &connection{
		ConnectionImplBase: driverbase.NewConnectionImplBase(db.Base()),
		service:            service,
		storage:            storageClient,
		options:            db.options.clone(),
	}
	connection := driverbase.NewConnectionBuilder(c).
		WithTableTypeLister(c).
		WithDbObjectsEnumerator(c).
		WithConcurrency(4).
		Connection()
	return connectionWithStatistics{Connection: connection, ConnectionGetStatistics: c}, nil
}

type connection struct {
	driverbase.ConnectionImplBase
	service *odps.Client
	storage *storage.Client
	options *queryOptions
}

func (c *connection) GetOption(ctx context.Context, key string) (string, error) {
	switch key {
	case adbc.OptionKeyCurrentCatalog:
		return c.service.Scope().Project, nil
	case adbc.OptionKeyCurrentDbSchema:
		if schema := c.service.Scope().Schema; schema != "" {
			return schema, nil
		}
	}
	if value, ok := c.options.stringValue(key); ok {
		return value, nil
	}
	return c.ConnectionImplBase.GetOption(ctx, key)
}

func (c *connection) Close(context.Context) error {
	c.storage.Close()
	c.service.CloseIdleConnections()
	return nil
}

func (c *connection) NewStatement(context.Context) (adbc.StatementWithContext, error) {
	return &statement{
		StatementImplBase: driverbase.NewStatementImplBase(c.Base(), c.ErrorHelper),
		connection:        c,
		options:           c.options.clone(),
	}, nil
}

type statement struct {
	driverbase.StatementImplBase
	connection *connection
	options    *queryOptions
	query      string
	ingest     ingestOptions
	bound      array.RecordReader
	mu         sync.Mutex
	active     *queryExecution
}

func (st *statement) SetSqlQuery(_ context.Context, query string) error {
	st.replaceExecution(nil)
	st.replaceBinding(nil)
	st.ingest = ingestOptions{}
	st.query = strings.TrimSpace(query)
	if st.query != "" && !strings.HasSuffix(st.query, ";") {
		// MaxCompute requires a terminating semicolon. A newline
		// keeps it outside any trailing single-line comment.
		st.query += "\n;"
	}
	return nil
}

func (st *statement) Close(context.Context) error {
	st.replaceExecution(nil)
	st.replaceBinding(nil)
	return nil
}

func (st *statement) Cancel(context.Context) error {
	st.mu.Lock()
	execution := st.active
	st.mu.Unlock()
	if execution == nil {
		return st.ErrorHelper.Errorf(adbc.StatusInvalidState, "no active query to cancel")
	}
	execution.cancel(context.Canceled)
	return nil
}

func (st *statement) replaceExecution(execution *queryExecution) {
	st.mu.Lock()
	old := st.active
	st.active = execution
	st.mu.Unlock()
	if old != nil {
		old.cancel(errResultInvalidated)
	}
}

func (st *statement) finishExecution(execution *queryExecution) {
	execution.cancel(nil)
	st.mu.Lock()
	if st.active == execution {
		st.active = nil
	}
	st.mu.Unlock()
}

func (st *statement) beginExecution(ctx context.Context) (*queryExecution, error) {
	if st.query == "" {
		return nil, st.ErrorHelper.Errorf(adbc.StatusInvalidState, "set a SQL query before executing")
	}
	if st.bound != nil {
		return nil, st.ErrorHelper.Errorf(adbc.StatusNotImplemented, "SQL parameters are unavailable")
	}
	return st.startExecution(ctx), nil
}

func (st *statement) startExecution(ctx context.Context) *queryExecution {
	timeout, hints := st.options.snapshot()
	execution := newQueryExecution(ctx, timeout)
	execution.hints = hints
	st.replaceExecution(execution)
	return execution
}

func (st *statement) ExecuteQuery(ctx context.Context) (array.RecordReader, int64, error) {
	execution, err := st.beginExecution(ctx)
	if err != nil {
		return nil, -1, err
	}
	var reader *storage.ArrowReader
	defer func() {
		if reader == nil {
			st.finishExecution(execution)
		}
	}()

	session, err := st.executeReadSession(execution)
	if err != nil {
		return nil, -1, err
	}
	reader, err = session.OpenReaderWithAllocator(execution.ctx, nil, st.connection.Alloc)
	if err != nil {
		return nil, -1, operationError("read result schema", err, execution.instanceID)
	}
	return newResultReader(reader, execution, func() { st.finishExecution(execution) }), -1, nil
}

func (st *statement) executeReadSession(execution *queryExecution) (*storage.ReadSession, error) {
	result, err := st.runSQL(execution, st.query)
	if err != nil {
		return nil, err
	}
	session, err := st.connection.storage.OpenSQLResult(execution.ctx, result.Ref(), storage.InstanceReadOptions{})
	if err != nil {
		return nil, operationError("open result session", err, execution.instanceID)
	}
	return session, nil
}

func (st *statement) ExecuteUpdate(ctx context.Context) (int64, error) {
	if st.ingest.table != "" {
		return st.executeIngest(ctx)
	}
	execution, err := st.beginExecution(ctx)
	if err != nil {
		return -1, err
	}
	defer st.finishExecution(execution)
	_, err = st.runSQL(execution, st.query)
	return -1, err
}

func (st *statement) runSQL(execution *queryExecution, sql string) (*odps.SQLResult, error) {
	ctx := execution.ctx
	if err := ctx.Err(); err != nil {
		return nil, operationError("submit SQL", err, "")
	}
	job, err := st.connection.service.SubmitSQL(ctx, odps.SQLRequest{
		Statement: sql,
		Options:   options.SQLTaskOptions{Hints: execution.hints},
	})
	if err != nil {
		return nil, failedRunningQuery(ctx, job, "submit SQL", err)
	}
	execution.instanceID = job.Ref().InstanceID
	result, err := job.Wait(ctx)
	if err != nil {
		return nil, failedRunningQuery(ctx, job, "wait for SQL", err)
	}
	return result, nil
}

func failedRunningQuery(ctx context.Context, job *odps.SQLJob, stage string, err error) adbc.Error {
	var ref odps.SQLJobRef
	if job != nil {
		ref = job.Ref()
	}
	var jobError *odps.SQLJobError
	if errors.As(err, &jobError) {
		err = jobError.Err
	}
	failure := operationError(stage, err, ref.InstanceID)
	if stage == "submit SQL" && ref.InstanceID == "" {
		var response restclient.HttpError
		if !errors.As(err, &response) || response.StatusCode >= http.StatusInternalServerError {
			failure.Msg += " (submission outcome unknown)"
		}
	}
	if job != nil && !ref.MaxQA && ctx.Err() != nil {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if job.Cancel(stopCtx) != nil {
			failure.Msg += " (instance termination could not be confirmed)"
		}
	}
	return failure
}
