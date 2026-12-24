// Package sqlconn wraps a database/sql pool so the same SQL text runs on SQLite and PostgreSQL
package sqlconn

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// Conn wraps a database/sql pool with its SQL dialect and ownership flag.
type Conn struct {
	db       *sql.DB
	postgres bool
	owned    bool
}

// NewSQLite wraps a SQLite pool; Close closes db when owned is true.
func NewSQLite(db *sql.DB, owned bool) *Conn {
	return &Conn{db: db, owned: owned}
}

// NewPostgres wraps a PostgreSQL pool; Close closes db when owned is true.
func NewPostgres(db *sql.DB, owned bool) *Conn {
	return &Conn{db: db, postgres: true, owned: owned}
}

// Postgres reports whether the connection uses the PostgreSQL dialect.
func (c *Conn) Postgres() bool {
	return c.postgres
}

// DB returns the underlying database/sql pool.
func (c *Conn) DB() *sql.DB {
	return c.db
}

// SetMaxOpenConns sets the maximum number of open connections.
func (c *Conn) SetMaxOpenConns(n int) {
	c.db.SetMaxOpenConns(n)
}

// Close closes an owned pool and leaves a shared pool open.
func (c *Conn) Close() error {
	if !c.owned {
		return nil
	}
	return c.db.Close()
}

// Rewrite replaces each ? outside string literals with $1, $2, and so on for PostgreSQL.
func Rewrite(query string, postgres bool) string {
	if !postgres || !strings.Contains(query, "?") {
		return query
	}
	var out strings.Builder
	out.Grow(len(query) + 8)
	param := 0
	for index := 0; index < len(query); index++ {
		char := query[index]
		if char == '\'' || char == '"' {
			end := index + 1
			for end < len(query) {
				if query[end] == char {
					if end+1 < len(query) && query[end+1] == char {
						end += 2
						continue
					}
					end++
					break
				}
				end++
			}
			out.WriteString(query[index:end])
			index = end - 1
			continue
		}
		if char == '?' {
			param++
			out.WriteByte('$')
			out.WriteString(strconv.Itoa(param))
			continue
		}
		out.WriteByte(char)
	}
	return out.String()
}

// ExecContext executes SQL, rewriting placeholders for PostgreSQL.
func (c *Conn) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return c.db.ExecContext(ctx, Rewrite(query, c.postgres), args...)
}

// Exec executes SQL, rewriting placeholders for PostgreSQL.
func (c *Conn) Exec(query string, args ...any) (sql.Result, error) {
	return c.db.Exec(Rewrite(query, c.postgres), args...)
}

// QueryContext queries rows, rewriting placeholders for PostgreSQL.
func (c *Conn) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return c.db.QueryContext(ctx, Rewrite(query, c.postgres), args...)
}

// Query queries rows, rewriting placeholders for PostgreSQL.
func (c *Conn) Query(query string, args ...any) (*sql.Rows, error) {
	return c.db.Query(Rewrite(query, c.postgres), args...)
}

// QueryRowContext queries one row, rewriting placeholders for PostgreSQL.
func (c *Conn) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return c.db.QueryRowContext(ctx, Rewrite(query, c.postgres), args...)
}

// QueryRow queries one row, rewriting placeholders for PostgreSQL.
func (c *Conn) QueryRow(query string, args ...any) *sql.Row {
	return c.db.QueryRow(Rewrite(query, c.postgres), args...)
}

// Begin starts a transaction.
func (c *Conn) Begin() (*Tx, error) {
	tx, err := c.db.Begin()
	if err != nil {
		return nil, err
	}
	return &Tx{tx: tx, postgres: c.postgres}, nil
}

// BeginTx starts a transaction with options.
func (c *Conn) BeginTx(ctx context.Context, options *sql.TxOptions) (*Tx, error) {
	tx, err := c.db.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return &Tx{tx: tx, postgres: c.postgres}, nil
}

// Tx is a transaction using the same dialect as its Conn.
type Tx struct {
	tx       *sql.Tx
	postgres bool
}

// ExecContext executes SQL, rewriting placeholders for PostgreSQL.
func (t *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.tx.ExecContext(ctx, Rewrite(query, t.postgres), args...)
}

// Exec executes SQL, rewriting placeholders for PostgreSQL.
func (t *Tx) Exec(query string, args ...any) (sql.Result, error) {
	return t.tx.Exec(Rewrite(query, t.postgres), args...)
}

// QueryContext queries rows, rewriting placeholders for PostgreSQL.
func (t *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, Rewrite(query, t.postgres), args...)
}

// Query queries rows, rewriting placeholders for PostgreSQL.
func (t *Tx) Query(query string, args ...any) (*sql.Rows, error) {
	return t.tx.Query(Rewrite(query, t.postgres), args...)
}

// QueryRowContext queries one row, rewriting placeholders for PostgreSQL.
func (t *Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, Rewrite(query, t.postgres), args...)
}

// QueryRow queries one row, rewriting placeholders for PostgreSQL.
func (t *Tx) QueryRow(query string, args ...any) *sql.Row {
	return t.tx.QueryRow(Rewrite(query, t.postgres), args...)
}

// Commit commits the transaction.
func (t *Tx) Commit() error {
	return t.tx.Commit()
}

// Rollback rolls back the transaction.
func (t *Tx) Rollback() error {
	return t.tx.Rollback()
}
