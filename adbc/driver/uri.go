// Licensed under the Apache License, Version 2.0.

package driver

import (
	"errors"
	"maps"
	"net/url"
	"strings"
)

// Keep parse errors independent of the URI, which may contain credentials.
func withURI(options map[string]string, raw string) (map[string]string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.Contains(raw, "#") {
		return nil, errors.New("invalid MaxCompute URI: expected a host without credentials or fragment")
	}
	switch u.Scheme {
	case "maxcompute":
		u.Scheme = "https"
	case "https", "http":
	default:
		return nil, errors.New("expected a maxcompute, https or http URI")
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("invalid MaxCompute URI query")
	}
	for key, values := range query {
		if (key != "project" && key != "schema") || len(values) != 1 || strings.TrimSpace(values[0]) == "" {
			return nil, errors.New("MaxCompute URI accepts only nonempty project and schema parameters, once each")
		}
	}
	u.RawQuery, u.ForceQuery = "", false
	query.Set("endpoint", u.String())
	merged := maps.Clone(options)
	for name, values := range query {
		key := "maxcompute." + name
		if value, ok := options[key]; ok && strings.TrimSpace(value) != values[0] {
			return nil, errors.New("MaxCompute URI conflicts with " + key)
		}
		merged[key] = values[0]
	}
	return merged, nil
}
