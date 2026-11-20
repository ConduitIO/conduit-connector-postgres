// Copyright © 2023 Meroxa, Inc.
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

package destination

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"text/template"

	"github.com/Masterminds/sprig/v3"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
)

type TableFn func(opencdc.Record) (string, error)

type Config struct {
	sdk.DefaultDestinationMiddleware

	// URL is the connection string for the Postgres database.
	// With TLS, SCRAM authentication does not use channel binding by default
	// (`channel_binding=disable`); add `channel_binding=require` to the URL to
	// require SCRAM-SHA-256-PLUS.
	// The destination describes every statement before it runs it
	// (`describe_exec`), so a column type change on a running pipeline takes
	// effect on the next write. Set `default_query_exec_mode` (in the URL or in
	// a service file) to `exec`, `simple_protocol`, `cache_describe` or
	// `cache_statement` to override. The cached modes save a round trip per
	// batch and check a per-table schema fingerprint. `cache_describe` never
	// creates named prepared statements, so it is not affected by
	// statement-sharing poolers. `cache_statement` is safe only on a direct
	// connection: behind PgBouncer (at any `max_prepared_statements`) or another
	// statement-sharing pooler it can convert values silently after a column
	// type change.
	URL string `json:"url" validate:"required"`
	// Table is used as the target table into which records are inserted.
	Table string `json:"table" default:"{{ index .Metadata \"opencdc.collection\" }}"`
}

func (c *Config) Validate(ctx context.Context) error {
	if _, err := pgx.ParseConfig(c.URL); err != nil {
		return fmt.Errorf("invalid url: %w", err)
	}

	if _, err := c.TableFunction(); err != nil {
		return fmt.Errorf("invalid table name or table function: %w", err)
	}

	err := c.DefaultDestinationMiddleware.Validate(ctx)
	if err != nil {
		return fmt.Errorf("middleware validation failed: %w", err)
	}

	return nil
}

// TableFunction returns a function that determines the table for each record individually.
// The function might be returning a static table name.
// If the table is neither static nor a template, an error is returned.
func (c *Config) TableFunction() (f TableFn, err error) {
	// Not a template, i.e. it's a static table name
	if !strings.HasPrefix(c.Table, "{{") && !strings.HasSuffix(c.Table, "}}") {
		return func(_ opencdc.Record) (string, error) {
			return c.Table, nil
		}, nil
	}

	// Try to parse the table
	t, err := template.New("table").Funcs(sprig.FuncMap()).Parse(c.Table)
	if err != nil {
		// The table is not a valid Go template.
		return nil, fmt.Errorf("table is neither a valid static table nor a valid Go template: %w", err)
	}

	// The table is a valid template, return TableFn.
	var buf bytes.Buffer
	return func(r opencdc.Record) (string, error) {
		buf.Reset()
		if err := t.Execute(&buf, r); err != nil {
			return "", fmt.Errorf("failed to execute table template: %w", execError(err))
		}
		return buf.String(), nil
	}, nil
}
