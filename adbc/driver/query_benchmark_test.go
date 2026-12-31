// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/aliyun/aliyun-odps-go-sdk/odps"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/account"
	"github.com/aliyun/aliyun-odps-go-sdk/odps/storage"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func BenchmarkQuery(b *testing.B) {
	endpoint := os.Getenv("MAXCOMPUTE_ADBC_BENCHMARK_ENDPOINT")
	if endpoint == "" {
		b.Skip("run via tests/run.sh --benchmark")
	}
	rows, err := strconv.ParseInt(os.Getenv("MAXCOMPUTE_ADBC_BENCHMARK_ROWS"), 10, 64)
	if err != nil || rows <= 0 {
		b.Fatal("benchmark requires a positive fixture row count")
	}
	const project = "adbc_fixture"
	const query = "SELECT id FROM benchmark_fixture"
	ctx := context.Background()
	b.Run("GoSDK", func(b *testing.B) {
		service, err := odps.NewClient(account.AccountFromEnv(), odps.ClientOptions{Endpoint: endpoint, Project: project})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(service.CloseIdleConnections)
		client, err := storage.Open(ctx, service, storage.ClientOptions{})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(client.Close)
		measureQuery(b, rows, func() (array.RecordReader, error) {
			job, err := service.SubmitSQL(ctx, odps.SQLRequest{Statement: query + ";"})
			if err != nil {
				return nil, err
			}
			result, err := job.Wait(ctx)
			if err != nil {
				return nil, err
			}
			session, err := client.OpenSQLResult(ctx, result.Ref(), storage.InstanceReadOptions{})
			if err != nil {
				return nil, err
			}
			return session.OpenReader(ctx, nil)
		})
	})
	b.Run("GoADBC", func(b *testing.B) {
		database, err := NewDriver(memory.NewGoAllocator()).NewDatabaseWithContext(ctx, map[string]string{
			"maxcompute.endpoint": endpoint,
			"maxcompute.project":  project,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer database.Close(ctx)
		connection, err := database.Open(ctx)
		if err != nil {
			b.Fatal(err)
		}
		defer connection.Close(ctx)
		statement, err := connection.NewStatement(ctx)
		if err != nil {
			b.Fatal(err)
		}
		defer statement.Close(ctx)
		if err := statement.SetSqlQuery(ctx, query); err != nil {
			b.Fatal(err)
		}
		measureQuery(b, rows, func() (array.RecordReader, error) {
			result, _, err := statement.ExecuteQuery(ctx)
			return result, err
		})
	})
}

func measureQuery(b *testing.B, expectedRows int64, execute func() (array.RecordReader, error)) {
	b.Helper()
	b.ReportAllocs()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	expectedSum := expectedRows * (expectedRows - 1) / 2
	var firstBatch, readTime time.Duration
	for b.Loop() {
		start := time.Now()
		reader, err := execute()
		if err != nil {
			b.Fatal(err)
		}
		readStart := time.Now()
		if !reader.Schema().Equal(schema) {
			reader.Release()
			b.Fatal("unexpected stream schema")
		}
		var rows, sum int64
		var ready time.Time
		for reader.Next() {
			if ready.IsZero() {
				ready = time.Now()
			}
			batch := reader.RecordBatch()
			if !batch.Schema().Equal(schema) {
				reader.Release()
				b.Fatal("unexpected batch schema")
			}
			rows += batch.NumRows()
			for _, value := range batch.Column(0).(*array.Int64).Int64Values() {
				sum += value
			}
		}
		readTime += time.Since(readStart)
		err = reader.Err()
		reader.Release()
		if err != nil || rows != expectedRows || sum != expectedSum {
			b.Fatalf("rows=%d checksum=%d err=%v", rows, sum, err)
		}
		firstBatch += ready.Sub(start)
	}
	b.ReportMetric(float64(firstBatch.Nanoseconds())/float64(b.N), "ns/first_batch")
	rowsPerSecond := float64(expectedRows) * float64(b.N) / readTime.Seconds()
	b.ReportMetric(rowsPerSecond, "rows/s")
	b.ReportMetric(rowsPerSecond*8/(1<<20), "MiB/s")
}
