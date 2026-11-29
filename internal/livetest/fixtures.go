// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package livetest holds the naming rules shared by the tests that talk to a
// real MaxCompute service. It has no effect unless the live opt-in is set, and
// every function here is pure: it reads environment values and formats names,
// so the rules can be tested offline.
package livetest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
)

// EnvRunID names the namespace for the fixtures of one test run. When it is
// set, every object the live tests create themselves is prefixed with it, so
// two runs against the same project cannot see or delete each other's objects.
// When it is unset the names stay exactly as they have always been, which
// keeps a run working against fixtures a human created earlier.
const EnvRunID = "MAXCOMPUTE_LIVE_RUN_ID"

// EnvRunIndex is the matrix-leg discriminator. GitHub exports no environment
// variable for a matrix leg: GITHUB_JOB is the job_id, shared by every leg of
// that job, and strategy.job-index exists only as a context property. A live
// matrix job therefore has to pass the leg through explicitly, e.g.
//
//	env:
//	  MAXCOMPUTE_LIVE_RUN_INDEX: ${{ strategy.job-index }}
//
// Without it, two legs of one job fall back to the same namespace, and the
// fallback separates runs, attempts and job ids but not legs.
const EnvRunIndex = "MAXCOMPUTE_LIVE_RUN_INDEX"

// EnvKeepFixtures, set to "1", leaves run-scoped fixtures in place after the
// live tests finish. It exists for debugging a failed run; nothing reads it in
// this package, the live test binaries do.
const EnvKeepFixtures = "MAXCOMPUTE_LIVE_KEEP_FIXTURES"

// maxPrefixLength bounds the namespace part of a name. MaxCompute allows 128
// characters in an identifier and the longest base below is 44, so the sum
// always fits.
const maxPrefixLength = 40

// digestLength is the short fingerprint of the raw identity that makes a
// sanitized prefix unique again. Six hex characters are 16.7 million values,
// which is more than enough for the handful of identities one project sees.
const digestLength = 6

// Bases lists every object name that the live tests create themselves, spelled
// exactly as the tests spell it, because that is how the guard test finds it.
// Objects that only exist because someone made them in the regression project
// (the "mv" and "tunnel" schemas, the "test" and "testtable" tables read by the
// examples) are deliberately absent: renaming those would break the tests that
// read them, so they stay bare and are documented where they are used. The list
// does carry not_exists, which nothing creates: it is the object a test asserts
// is absent, and only a run-scoped name makes that assertion mean what it says.
//
// internal/livetest/fixtures_test.go pins this list against the sites that use
// it, and odps/live_fixture_guard_test.go fails if any of these names appears
// as a literal in a live-path file.
func Bases() []string {
	return []string{
		"data_type_demo",
		"ExampleTunnel_Preview",
		"exist_schema",
		"has_struct",
		"new_schema",
		"not_exists",
		"odps_sdk_geography_test_go",
		"overwrite_test",
		"sale_detail",
		"simple_struct",
		"table1",
		"table2",
		"to_delete_schema",
		"TestStreamUploadSessionTest_SchemaEvolution",
		"tunnel_complex_null_e2e",
		"upload_create_partition_test",
		"upload_sample_arrow",
		"user",
		"user_temp",
	}
}

// RunID returns the namespace for this run, or "" when the run is configured
// to use the shared legacy names. RunIDFrom documents where the value comes
// from.
func RunID() string {
	return RunIDFrom(os.LookupEnv)
}

// Fixture returns the name this run uses for the fixture identified by base.
// With no namespace configured the name is returned unchanged.
func Fixture(base string) string {
	return FixtureFrom(os.LookupEnv, base)
}

// RunIDFrom reports the fixture namespace held by lookup, in this order:
//
//  1. MAXCOMPUTE_LIVE_RUN_ID, for a local run or any runner the SDK does not
//     know about, and the only way to name a matrix leg by hand;
//  2. GITHUB_RUN_ID with GITHUB_RUN_ATTEMPT, GITHUB_JOB and, when the job
//     passes it, MAXCOMPUTE_LIVE_RUN_INDEX joined, because two attempts of one
//     run and two jobs of one run would otherwise share a namespace;
//  3. empty, meaning the shared legacy names.
//
// Step 2 is the whole of what Actions gives a step for free. GITHUB_JOB is the
// job_id (docs.github.com, "Default environment variables"), and every leg of a
// matrix job reports the same one, so a live matrix job must set
// MAXCOMPUTE_LIVE_RUN_INDEX from strategy.job-index or set the run id itself.
func RunIDFrom(lookup func(key string) (string, bool)) string {
	if v, ok := lookup(EnvRunID); ok {
		if s := Sanitize(v); s != "" {
			return s
		}
	}

	runID, ok := lookup("GITHUB_RUN_ID")
	if !ok {
		return ""
	}
	attempt, _ := lookup("GITHUB_RUN_ATTEMPT")
	job, _ := lookup("GITHUB_JOB")
	index, indexSet := lookup(EnvRunIndex)
	if strings.TrimSpace(index) == "" {
		index, indexSet = "", false
	}

	// The readable part keeps the dashes a person expects to see. Uniqueness
	// comes from hostedIdentity, because a job id may itself contain a dash and
	// "live" at leg 0 would otherwise be indistinguishable from a job named
	// "live-0" with no leg at all.
	display := job
	for _, field := range []string{attempt, runID} {
		display = field + "-" + display
	}
	if indexSet {
		display += "-" + index
	}
	return normalize(display, hostedIdentity(runID, attempt, job, index, indexSet))
}

// hostedIdentity serializes the four hosted fields so that neither an empty
// value nor a dash can be confused with a neighbour: each field is written with
// its own length, and an absent leg is written as "-" rather than as the empty
// field or the leg index 0.
func hostedIdentity(runID, attempt, job, index string, indexSet bool) string {
	fields := []string{tupleField(runID), tupleField(attempt), tupleField(job)}
	if indexSet {
		fields = append(fields, tupleField(index))
	} else {
		fields = append(fields, "-")
	}
	return strings.Join(fields, "|")
}

func tupleField(value string) string {
	return fmt.Sprintf("%d:%s", len(value), value)
}

// Sanitize turns one caller-supplied identity into a namespace. It is the
// single-argument case of normalize, where the readable text and the thing
// hashed are the same string.
//
// Boundary worth knowing before you pick a run id: a value that is already a
// valid prefix is returned unchanged, so nothing stops a hand-written id from
// colliding with the normalized form of a different one - "ci_a_a59c45" written
// literally is what "ci-a" normalizes to. Callers choosing explicit overrides
// own that decision; the helper guarantees distinctness for the hosted
// identities it composes, not for names typed by hand. Sanitize is idempotent,
// which is what makes copying an existing namespace back in safe.
func Sanitize(raw string) string {
	return normalize(raw, raw)
}

// normalize keeps the readable part of display and appends a short digest of
// identity whenever the readable part does not describe that identity exactly.
func normalize(display, identity string) string {
	readable := readablePrefix(display)
	if readable == "" {
		return ""
	}
	if display == identity && readable == display && len(display) <= maxPrefixLength {
		return readable
	}

	sum := sha256.Sum256([]byte(identity))
	digest := hex.EncodeToString(sum[:])[:digestLength]
	if len(readable)+1+digestLength > maxPrefixLength {
		readable = strings.Trim(readable[:maxPrefixLength-1-digestLength], "_")
	}
	if readable == "" {
		return "r" + digest
	}
	return readable + "_" + digest
}

// FixtureFrom formats base with the namespace held by lookup. A name is built
// as "<namespace>_<base>", which stays a valid MaxCompute identifier because
// the namespace is sanitized to lower case letters, digits and underscores and
// is produced by Sanitize.
//
// With no namespace, base is returned byte for byte: that is what keeps the
// live tests pointed at fixtures a human created before namespaces existed.
func FixtureFrom(lookup func(key string) (string, bool), base string) string {
	prefix := RunIDFrom(lookup)
	if prefix == "" {
		return base
	}
	return prefix + "_" + base
}

// readablePrefix maps arbitrary runner identifiers onto the character set
// MaxCompute accepts in an identifier. Anything that is not a letter, a digit
// or an underscore becomes an underscore, runs of underscores collapse, and
// leading or trailing ones are dropped. A result that starts with a digit gets
// an "r" in front of it, and an empty result means "no namespace".
func readablePrefix(raw string) string {
	var b strings.Builder
	lastUnderscore := false

	for _, r := range strings.ToLower(raw) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			lastUnderscore = false
		default:
			if !lastUnderscore && b.Len() > 0 {
				b.WriteByte('_')
				lastUnderscore = true
			}
		}
	}

	out := strings.Trim(b.String(), "_")
	if out == "" {
		return ""
	}
	if out[0] >= '0' && out[0] <= '9' {
		out = "r" + out
	}
	if len(out) > maxPrefixLength {
		out = strings.Trim(out[:maxPrefixLength], "_")
	}
	return out
}
