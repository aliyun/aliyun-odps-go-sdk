// Licensed under the Apache License, Version 2.0.

package datatype_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aliyun/aliyun-odps-go-sdk/odps/datatype"
)

// TestParseCharAndVarCharWidthBounds covers the type-name side of the same
// contract as the data constructors: char(n) is legal for 1~255 and
// varchar(n) for 1~65535, and the rejection names the range the caller broke.
func TestParseCharAndVarCharWidthBounds(t *testing.T) {
	legal := map[string]string{
		"char(1)": "CHAR(1)", "char(255)": "CHAR(255)",
		"varchar(1)": "VARCHAR(1)", "varchar(65535)": "VARCHAR(65535)",
		"array<varchar(65535)>": "ARRAY<VARCHAR(65535)>",
	}
	for name, want := range legal {
		typ, err := datatype.ParseDataType(name)
		require.NoError(t, err)
		require.Equal(t, want, typ.Name())
	}

	for _, test := range []struct {
		name string
		want string
	}{
		{"char(0)", "length of char is 1~255, get 0"},
		{"char(256)", "length of char is 1~255, get 256"},
		{"varchar(0)", "length of varchar is 1~65535, get 0"},
		{"varchar(65536)", "length of varchar is 1~65535, get 65536"},
		{"map<varchar(65536),int>", "length of varchar is 1~65535, get 65536"},
	} {
		t.Run(test.name, func(t *testing.T) {
			typ, err := datatype.ParseDataType(test.name)
			require.ErrorContains(t, err, test.want)
			require.Nil(t, typ)
		})
	}
}
