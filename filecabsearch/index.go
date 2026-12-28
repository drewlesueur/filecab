// Package filecabsearch coordinates opt-in, single-process search over
// application-selected fields. Only the application reads Filecab records
// and determines which results the caller may see.
package filecabsearch

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Schema explicitly lists every field an adapter may submit.
type Schema struct {
	Collection, Version string
	Text, Filters       []string
}

// Change replaces a document or removes it by ID. IDs include the tenant.
// Locator is source-specific metadata for bounded live membership checks.
type Change struct {
	ID, Revision  string
	Delete        bool
	Text, Filters map[string]string
	Date, Locator int64
}

// Request restricts a search to the supplied filters and [From, Until).
// Zero date bounds are open. After is an opaque position from a prior match.
type Request struct {
	Text        string
	Filters     map[string]string
	From, Until int64
	Limit       int
	After       string
}

// Match identifies a candidate. Start and End are UTF-8 byte offsets
// in the verified original field. End is exclusive.
type Match struct {
	ID, Revision, Field string
	Start, End          int
	Locator             int64
	After               string
}

// Engine owns one source, schema and generation. Apply must be idempotent
// and acknowledge only durable batches. Search must enforce filters, return
// at most Limit matches in score desc, date desc, ID asc order, and supply
// a nonempty resume position of at most 1024 bytes for each match.
// Implementations must support concurrent searches and one writer, respect
// context cancellation, and treat inputs as read-only.
type Engine interface {
	Apply(context.Context, []Change) error
	Search(context.Context, Request) ([]Match, error)
}

var (
	ErrExpired = errors.New("search expired")
	ErrInvalid = errors.New("invalid index operation")
)

// Index binds an engine to one schema and a private set of cursors.
// Use one Index per engine and submit all writes through Apply.
type Index struct {
	schema  Schema
	engine  Engine
	cursors cipher.AEAD
	epoch   atomic.Uint64
}

// New validates the schema and generates a fresh, process-local cursor key.
func New(schema Schema, engine Engine) (*Index, error) {
	if engine == nil || schema.Collection == "" || schema.Version == "" || len(schema.Text) == 0 {
		return nil, ErrInvalid
	}
	seen := make(map[string]bool)
	for _, fields := range [][]string{schema.Text, schema.Filters} {
		for _, name := range fields {
			if name == "" || !utf8.ValidString(name) || seen[name] {
				return nil, ErrInvalid
			}
			seen[name] = true
		}
	}
	schema.Text, schema.Filters = slices.Clone(schema.Text), slices.Clone(schema.Filters)
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	cursors, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Index{schema: schema, engine: engine, cursors: cursors}, nil
}

func allowed(fields map[string]string, names []string) bool {
	for name := range fields {
		if !slices.Contains(names, name) {
			return false
		}
	}
	return true
}

// Apply validates up to 100 changes before submitting the batch. A second
// simultaneous writer is rejected. Retry a failed batch idempotently.
func (i *Index) Apply(ctx context.Context, changes []Change) error {
	if len(changes) == 0 {
		return nil
	}
	if len(changes) > 100 {
		return ErrInvalid
	}
	for _, c := range changes {
		if c.ID == "" || (!c.Delete && (c.Revision == "" || len(c.Text) == 0)) ||
			!allowed(c.Text, i.schema.Text) || !allowed(c.Filters, i.schema.Filters) {
			return ErrInvalid
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Odd epochs fence readers during a write. Even a failed write can
	// have changed a subset of the index.
	epoch := i.epoch.Load()
	if epoch%2 != 0 || !i.epoch.CompareAndSwap(epoch, epoch+1) {
		return ErrInvalid
	}
	defer i.epoch.Add(1)
	return i.engine.Apply(ctx, changes)
}

// A suppressed hit can be the last inspected sort position on a page.
// Keep its ID confidential. Prefix each token with its fresh GCM nonce.
func (i *Index) seal(binding []byte, value string) (string, error) {
	nonce := make([]byte, i.cursors.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	data := i.cursors.Seal(nonce, nonce, []byte(value), binding)
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func (i *Index) open(binding []byte, token string) (string, error) {
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	n := i.cursors.NonceSize()
	if err != nil || len(data) < n+i.cursors.Overhead() {
		return "", ErrExpired
	}
	value, err := i.cursors.Open(nil, data[:n], data[n:], binding)
	if err != nil {
		return "", ErrExpired
	}
	return string(value), nil
}

// Search returns candidates and a snapshot valid for up to 90 seconds.
// Derive scope and mandatory filters from live permissions. Recheck each
// candidate's membership, ownership, revision and visibility before use.
// To continue, supply the snapshot and the last inspected match's After.
// On ErrExpired, clear both and start again.
func (i *Index) Search(ctx context.Context, scope string, q Request, snapshot string) ([]Match, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	epoch := i.epoch.Load()
	if epoch%2 != 0 {
		return nil, "", ErrExpired
	}
	if scope == "" || q.Limit < 1 || q.Limit > 100 || !allowed(q.Filters, i.schema.Filters) ||
		len(snapshot) > 256 || len(q.After) > 1536 {
		return nil, "", ErrInvalid
	}
	// JSON replaces malformed UTF-8. Reject it before binding authorization
	// and query values so distinct inputs cannot share a cursor.
	if !utf8.ValidString(scope) || !utf8.ValidString(q.Text) {
		return nil, "", ErrInvalid
	}
	for _, value := range q.Filters {
		if !utf8.ValidString(value) {
			return nil, "", ErrInvalid
		}
	}
	after := q.After
	q.After = ""
	binding, err := json.Marshal([]any{epoch, scope, q})
	if err != nil {
		return nil, "", err
	}
	now := time.Now().Unix()
	if snapshot == "" {
		if after != "" {
			return nil, "", ErrExpired
		}
		snapshot, err = i.seal(binding, strconv.FormatInt(now+90, 10))
		if err != nil {
			return nil, "", err
		}
	} else {
		value, err := i.open(binding, snapshot)
		if err != nil {
			return nil, "", err
		}
		expiry, err := strconv.ParseInt(value, 10, 64)
		if err != nil || expiry <= now {
			return nil, "", ErrExpired
		}
	}
	if after != "" {
		q.After, err = i.open([]byte(snapshot), after)
		if err != nil {
			return nil, "", err
		}
	}
	hits, err := i.engine.Search(ctx, q)
	if err != nil {
		return nil, "", err
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if epoch != i.epoch.Load() {
		return nil, "", ErrExpired
	}
	if len(hits) > q.Limit {
		return nil, "", ErrInvalid
	}
	// Engines may share immutable result slices between readers.
	hits = slices.Clone(hits)
	for n, h := range hits {
		if h.ID == "" || h.Revision == "" || !slices.Contains(i.schema.Text, h.Field) ||
			h.Start < 0 || h.End <= h.Start || len(h.After) > 1024 || h.After == "" {
			return nil, "", ErrInvalid
		}
		hits[n].After, err = i.seal([]byte(snapshot), h.After)
		if err != nil {
			return nil, "", err
		}
	}
	return hits, snapshot, nil
}
