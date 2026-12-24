package storage

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Mag1cFall/Antigravity2API/internal/sqlconn"
)

// postgresBackend stores state files in the state_files table.
type postgresBackend struct {
	conn    *sqlconn.Conn
	secrets []string
}

func (p *postgresBackend) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), opTimeout)
}

func (p *postgresBackend) mask(err error) error {
	return maskError(err, p.secrets)
}

// storageKey normalizes a path to the slash-separated key stored in state_files.
func storageKey(path string) string {
	cleaned := filepath.ToSlash(filepath.Clean(path))
	return strings.TrimPrefix(cleaned, "./")
}

func escapeLike(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `%`, `\%`)
	return strings.ReplaceAll(value, `_`, `\_`)
}

func (p *postgresBackend) Ensure(string) error {
	return nil
}

func (p *postgresBackend) ReadFile(path string) ([]byte, error) {
	ctx, cancel := p.ctx()
	defer cancel()
	var data []byte
	err := p.conn.QueryRowContext(ctx, `SELECT data FROM state_files WHERE path = $1`, storageKey(path)).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	if err != nil {
		return nil, p.mask(err)
	}
	return data, nil
}

func (p *postgresBackend) WriteFile(path string, data []byte, _ fs.FileMode) error {
	ctx, cancel := p.ctx()
	defer cancel()
	_, err := p.conn.ExecContext(ctx,
		`INSERT INTO state_files (path, data, updated_at) VALUES ($1, $2, NOW())
		 ON CONFLICT (path) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW()`,
		storageKey(path), data)
	return p.mask(err)
}

func (p *postgresBackend) Stat(path string) (fs.FileInfo, error) {
	ctx, cancel := p.ctx()
	defer cancel()
	var size int64
	var updated time.Time
	err := p.conn.QueryRowContext(ctx,
		`SELECT octet_length(data), updated_at FROM state_files WHERE path = $1`,
		storageKey(path)).Scan(&size, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &fs.PathError{Op: "stat", Path: path, Err: fs.ErrNotExist}
	}
	if err != nil {
		return nil, p.mask(err)
	}
	return stateInfo{
		name:    filepath.Base(path),
		size:    size,
		modTime: updated,
	}, nil
}

func (p *postgresBackend) ReadDir(path string) ([]fs.DirEntry, error) {
	base := storageKey(path)
	prefix := base
	if base == "." || base == "/" || base == "" {
		prefix = ""
	} else {
		prefix = strings.TrimSuffix(base, "/") + "/"
	}
	pattern := escapeLike(prefix) + "%"
	ctx, cancel := p.ctx()
	defer cancel()
	rows, err := p.conn.QueryContext(ctx,
		`SELECT path, octet_length(data), updated_at FROM state_files WHERE path LIKE $1 ESCAPE '\'`,
		pattern)
	if err != nil {
		return nil, p.mask(err)
	}
	defer rows.Close()

	entries := map[string]stateInfo{}
	for rows.Next() {
		var stored string
		var size int64
		var updated time.Time
		if err := rows.Scan(&stored, &size, &updated); err != nil {
			return nil, p.mask(err)
		}
		rest := stored
		if prefix != "" {
			if !strings.HasPrefix(stored, prefix) {
				continue
			}
			rest = strings.TrimPrefix(stored, prefix)
		}
		if rest == "" {
			continue
		}
		name, _, nested := strings.Cut(rest, "/")
		if name == "" {
			continue
		}
		entry := entries[name]
		entry.name = name
		if nested {
			entry.dir = true
		} else {
			entry.size = size
			entry.modTime = updated
		}
		entries[name] = entry
	}
	if err := rows.Err(); err != nil {
		return nil, p.mask(err)
	}

	names := slices.Sorted(maps.Keys(entries))
	result := make([]fs.DirEntry, 0, len(names))
	for _, name := range names {
		result = append(result, stateEntry{stateInfo: entries[name]})
	}
	return result, nil
}

func (p *postgresBackend) Remove(path string) error {
	ctx, cancel := p.ctx()
	defer cancel()
	result, err := p.conn.ExecContext(ctx, `DELETE FROM state_files WHERE path = $1`, storageKey(path))
	if err != nil {
		return p.mask(err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return p.mask(err)
	}
	if affected == 0 {
		return &fs.PathError{Op: "remove", Path: path, Err: fs.ErrNotExist}
	}
	return nil
}

func (p *postgresBackend) RemoveAll(path string) error {
	base := storageKey(path)
	if base == "." || base == "/" || base == "" {
		pattern := "%"
		ctx, cancel := p.ctx()
		defer cancel()
		_, err := p.conn.ExecContext(ctx, `DELETE FROM state_files WHERE path LIKE $1 ESCAPE '\'`, pattern)
		return p.mask(err)
	}
	prefix := strings.TrimSuffix(base, "/") + "/"
	pattern := escapeLike(prefix) + "%"
	ctx, cancel := p.ctx()
	defer cancel()
	_, err := p.conn.ExecContext(ctx,
		`DELETE FROM state_files WHERE path = $1 OR path LIKE $2 ESCAPE '\'`,
		base, pattern)
	return p.mask(err)
}

func (p *postgresBackend) MkdirAll(string, fs.FileMode) error {
	return nil
}
