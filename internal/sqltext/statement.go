// Licensed under the Apache License, Version 2.0.

// Package sqltext handles quoted literals and comments in MaxCompute SQL.
package sqltext

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// SingleStatement extracts one statement, excluding its optional terminator.
// Comments and whitespace may follow the terminator.
func SingleStatement(sql string) (string, error) {
	limit := len(sql)
	hasContent := false
	for i := 0; i < len(sql); {
		end, comment, err := SkipQuotedOrComment(sql, i)
		if err != nil {
			return "", err
		}
		if comment {
			i = end
			continue
		}
		r, size := utf8.DecodeRuneInString(sql[i:])
		if unicode.IsSpace(r) {
			i += size
			continue
		}
		if i > limit {
			return "", errors.New("only one SQL statement is supported")
		}
		if r == ';' {
			limit = i
		} else {
			hasContent = true
		}
		i = max(i+size, end)
	}
	if !hasContent {
		return "", errors.New("a SQL statement is required")
	}
	return strings.TrimSpace(sql[:limit]), nil
}

// SkipQuotedOrComment returns the offset after a quoted literal, identifier,
// or comment at start. It returns start when none starts there.
func SkipQuotedOrComment(sql string, start int) (end int, comment bool, err error) {
	tail := sql[start:]
	c := tail[0]
	switch {
	case strings.HasPrefix(tail, "--"):
		n := strings.IndexAny(tail[2:], "\r\n")
		if n < 0 {
			return len(sql), true, nil
		}
		return start + 2 + n, true, nil
	case strings.HasPrefix(tail, "/*"):
		n := strings.Index(tail[2:], "*/")
		if n < 0 {
			return start, true, errors.New("unterminated SQL block comment")
		}
		return start + 4 + n, true, nil
	case (c == 'r' || c == 'R') && (start == 0 || !IdentifierByte(sql[start-1])) &&
		len(tail) >= 3 && (tail[1] == '\'' || tail[1] == '"') && tail[2] == '(':
		n := strings.Index(tail[3:], ")"+string(tail[1]))
		if n < 0 {
			return start, false, errors.New("unterminated SQL raw string")
		}
		return start + 5 + n, false, nil
	case c == '\'' || c == '"' || c == '\x60':
		n, err := skipQuote(sql, start)
		return n, false, err
	default:
		return start, false, nil
	}
}

// IdentifierByte reports whether c is part of an ASCII SQL identifier.
func IdentifierByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= '0' && c <= '9'
}

func skipQuote(sql string, start int) (int, error) {
	quote := sql[start]
	for i := start + 1; i < len(sql); i++ {
		if sql[i] == '\\' && quote != '\x60' {
			i++
			continue
		}
		if sql[i] == quote {
			if i+1 < len(sql) && sql[i+1] == quote {
				i++
				continue
			}
			return i + 1, nil
		}
	}
	return start, errors.New("unterminated SQL quote")
}
