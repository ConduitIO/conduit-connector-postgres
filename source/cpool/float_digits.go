// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cpool

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	floatDigitsParam = "extra_float_digits"
	// floatDigitsWant is the value every connection of the pool must run
	// with. At 0 (the Postgres default before 12 and Supabase's setting) a
	// float4 is written with 6 significant digits and a float8 with 15, which
	// does not round-trip; at 1 or more Postgres writes the shortest text that
	// does. 3 is what Debezium mode already pins and is accepted by every
	// supported server.
	floatDigitsWant = "3"

	// CodeFloatDigitsUnpinned is the stable code of the refusal to use a
	// connection whose extra_float_digits could not be set to 3.
	CodeFloatDigitsUnpinned = "postgres.source.float_digits_unpinned"
)

// FloatDigitsError is the refusal to use a connection that formats floats
// with fewer digits than they need. Its message starts with the code.
type FloatDigitsError struct {
	// Got is the value the session reports, empty if it could not be read.
	Got string
	// Cause is the underlying error, if any.
	Cause error
}

func (e *FloatDigitsError) Error() string {
	s := fmt.Sprintf("%s: the session has %s=%q, not %q, so float4 and float8 values would be rounded (url)",
		CodeFloatDigitsUnpinned, floatDigitsParam, e.Got, floatDigitsWant)
	if e.Cause != nil {
		s += ": " + e.Cause.Error()
	}
	return s + ". Fix: connect directly to Postgres or through a session-mode pooler that forwards SET," +
		" or set extra_float_digits=3 for the role (ALTER ROLE ... SET extra_float_digits = 3)"
}

func (e *FloatDigitsError) Unwrap() error { return e.Cause }

// Code returns CodeFloatDigitsUnpinned.
func (*FloatDigitsError) Code() string { return CodeFloatDigitsUnpinned }

// sqlRunner runs one statement and returns the first cell of its first row
// ("" for a statement without rows).
type sqlRunner func(ctx context.Context, sql string) (string, error)

// simpleRunner runs statements over the simple query protocol, the only one a
// replication connection accepts.
func simpleRunner(conn *pgconn.PgConn) sqlRunner {
	return func(ctx context.Context, sql string) (string, error) {
		res, err := conn.Exec(ctx, sql).ReadAll()
		if err != nil {
			return "", err
		}
		if len(res) == 1 && len(res[0].Rows) == 1 && len(res[0].Rows[0]) == 1 {
			return string(res[0].Rows[0][0]), nil
		}
		return "", nil
	}
}

// pinFloatDigits makes sure the session runs with extra_float_digits=3. The
// startup parameter normally does it; a pooler that drops startup parameters
// (PgBouncer ignores this one by design) leaves the server's value, so the
// value is read back, set once with SET if it differs, read again, and the
// connection is refused if it still differs.
func pinFloatDigits(ctx context.Context, run sqlRunner) error {
	got, err := run(ctx, "SHOW "+floatDigitsParam)
	if err == nil && got == floatDigitsWant {
		return nil
	}
	if err == nil {
		if _, serr := run(ctx, "SET "+floatDigitsParam+" = "+floatDigitsWant); serr != nil {
			err = serr
		} else {
			got, err = run(ctx, "SHOW "+floatDigitsParam)
		}
	}
	// Invariant 6: never read floats from a session that rounds them.
	// guard: float-digits-pinned tests=TestPinFloatDigits
	if err != nil || got != floatDigitsWant {
		return &FloatDigitsError{Got: got, Cause: err}
	}
	return nil
}

// VerifyFloatDigits reads extra_float_digits on the session of q (a
// transaction or connection) and returns a *FloatDigitsError unless it is 3.
// The snapshot calls it for reads whose results come back as text
// (default_query_exec_mode=simple_protocol), where the setting changes the
// values; pinning happens at connect, this is the check on the very session
// that reads the rows (a pooler can hand out another server connection).
func VerifyFloatDigits(ctx context.Context, q interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}) error {
	var got string
	err := q.QueryRow(ctx, "SHOW "+floatDigitsParam).Scan(&got)
	if err != nil || got != floatDigitsWant {
		return &FloatDigitsError{Got: got, Cause: err}
	}
	return nil
}
