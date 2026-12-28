// Licensed under the Apache License, Version 2.0.

package sqltext

import "testing"

func TestSingleStatement(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{" SELECT 1 ", "SELECT 1"},
		{"SELECT 1; -- end\r\n /* done */", "SELECT 1"},
		{"SELECT 'a;''b', `x;y`; ", "SELECT 'a;''b', `x;y`"},
		{"SELECT 'a\\'b;c', \"x;y\"", "SELECT 'a\\'b;c', \"x;y\""},
		{"SELECT r'(a;b)', R\"(c;d)\";", "SELECT r'(a;b)', R\"(c;d)\""},
		{"/* ; */ SELECT 名称 -- ;\nFROM t;", "/* ; */ SELECT 名称 -- ;\nFROM t"},
	} {
		got, err := SingleStatement(tc.input)
		if err != nil || got != tc.want {
			t.Errorf("SingleStatement(%q) = %q, %v, want %q", tc.input, got, err, tc.want)
		}
	}
}

func TestSingleStatementRejectsInvalidInput(t *testing.T) {
	for _, sql := range []string{
		"", " -- comment", "/* comment */;", ";", "SELECT 1;;",
		"SELECT 1; /* comment */ SELECT 2", "SELECT 1; -- end\n'other'",
		"SELECT 'unfinished", "SELECT `unfinished", "SELECT r'(unfinished", "SELECT 1 /*",
	} {
		if got, err := SingleStatement(sql); err == nil {
			t.Errorf("SingleStatement(%q) accepted %q", sql, got)
		}
	}
}
