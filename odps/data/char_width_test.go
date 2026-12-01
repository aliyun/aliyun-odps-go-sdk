// Licensed under the Apache License, Version 2.0.

package data_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aliyun/aliyun-odps-go-sdk/odps/data"
)

// TestCharAndVarCharDeclaredWidthBounds pins the declared widths the value
// constructors accept. MaxCompute SQL builds a char column only for 1~255 and
// a varchar column only for 1~65535, so constructing a data.Char /
// data.VarChar outside that range has to fail here rather than yield a value
// whose type the service rejects later.
func TestCharAndVarCharDeclaredWidthBounds(t *testing.T) {
	for _, kind := range []struct {
		name  string
		typ   string
		make  func(int, string) error
		limit int
	}{
		{"MakeChar", "char", func(n int, s string) error { _, err := data.MakeChar(n, s); return err }, 255},
		{"NewChar", "char", func(n int, s string) error { _, err := data.NewChar(n, s); return err }, 255},
		{"MakeVarChar", "varchar", func(n int, s string) error { _, err := data.MakeVarChar(n, s); return err }, 65535},
		{"NewVarChar", "varchar", func(n int, s string) error { _, err := data.NewVarChar(n, s); return err }, 65535},
	} {
		t.Run(kind.name, func(t *testing.T) {
			rangeText := fmt.Sprintf("length of %s is 1~%d, get ", kind.typ, kind.limit)

			require.NoError(t, kind.make(1, ""))
			require.NoError(t, kind.make(kind.limit, ""))

			for _, outOfRange := range []int{kind.limit + 1, 0, -1} {
				err := kind.make(outOfRange, "")
				require.Error(t, err)
				require.Contains(t, err.Error(), rangeText)
				require.Contains(t, err.Error(), fmt.Sprintf("%d", outOfRange))
				// Compatibility, pinned on purpose: before this check a negative
				// width fell through to the value comparison and surfaced as a
				// CharOverflowError ("string length is 0, bigger than the max
				// length -1"). An invalid declaration is not an overflowing
				// value, so it must no longer match that error type.
				var overflow data.CharOverflowError
				require.NotErrorAs(t, err, &overflow)
			}

			// Declared width and stored value stay two separate checks: a legal
			// width that is too small for the value still reports an overflow.
			err := kind.make(2, strings.Repeat("x", 3))
			var overflow data.CharOverflowError
			require.ErrorAs(t, err, &overflow)
			require.Contains(t, err.Error(), "bigger than the max length 2")

			// The Unicode counting rule from the 1.0 line is unchanged by this
			// PR: width 1 takes one code point and rejects two, counting
			// code points rather than bytes.
			require.NoError(t, kind.make(1, "汉"))
			err = kind.make(1, "汉🙂")
			require.ErrorAs(t, err, &overflow)
			require.Contains(t, err.Error(), "bigger than the max length 1")
		})

		t.Run(kind.name+"/AtCap", func(t *testing.T) {
			if kind.typ == "char" {
				value, err := data.MakeChar(kind.limit, "ok")
				require.NoError(t, err)
				require.Equal(t, "CHAR(255)", value.Type().Name())
				require.Equal(t, "cast('ok' as char(255))", value.Sql())
				return
			}
			value, err := data.MakeVarChar(kind.limit, "ok")
			require.NoError(t, err)
			require.Equal(t, "VARCHAR(65535)", value.Type().Name())
			require.Equal(t, "cast('ok' as varchar(65535))", value.Sql())
		})
	}
}
