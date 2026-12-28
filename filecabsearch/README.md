# Filecab search

Import `github.com/drewlesueur/filecab/filecabsearch` to coordinate an application-owned search index. The package uses only the standard library. Filecab reads, saves and disk formats stay unchanged. This package supplies the engine interface, field validation and pagination. You supply a search engine and a trusted collection adapter.

## Integration

1. Give each environment, source, collection, schema version and generation its own private engine directory outside Filecab. Use one writer and one shared `Index` per engine. Keep index terms and checkpoints private.
2. Call `New` with explicit text and filter names. Enumerate the intended collection from a trusted source. Load current records, check ownership and project only declared fields. Include tenant and collection in each canonical ID. Include a revision that changes with searchable content and visibility.
3. Backfill existing records before enabling search. Submit up to 100 changes per `Apply`. Checkpoint only after durable acknowledgement. Retry failed batches idempotently. Reconcile from current records, including no-history changes. Confirm deletion from an authoritative source before submitting a delete. An interrupted scan cannot establish absence.
4. Derive the scope and mandatory filters from live authorization on every request. The scope binds pagination. The adapter and engine enforce access. Call `Search` with an empty snapshot and position for the first page. Verify each candidate against the current record, membership, owner, revision and permissions before exposing any content, count or link. Validate byte offsets against the verified field.
5. Resume with the returned snapshot and the last inspected match's `After`, including when a candidate was suppressed. Both are opaque. Restart from the first page on `ErrExpired`. Snapshots expire after 90 seconds, an attempted engine write (including a partial failure), or a restart.

See [the draft collection fixture](example_test.go) for a Filecab example using tenant-scoped JSON, atomic rename, edits and deletion. Its in-memory test engine only demonstrates the contract. Run `go test -race ./filecabsearch` from the module root to exercise the package in isolation.
