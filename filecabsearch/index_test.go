package filecabsearch

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
)

type testEngine struct {
	apply  func([]Change) error
	search func(Request) []Match
}

func (e testEngine) Apply(_ context.Context, changes []Change) error {
	return e.apply(changes)
}

func (e testEngine) Search(_ context.Context, q Request) ([]Match, error) {
	return e.search(q), nil
}

func schema() Schema {
	return Schema{Collection: "articles", Version: "1", Text: []string{"title"}, Filters: []string{"tenant"}}
}

func firstPage() Request {
	return Request{Text: "news", Filters: map[string]string{"tenant": "a"}, Limit: 1}
}

func match() Match {
	return Match{ID: "a/1", Revision: "r1", Field: "title", End: 4, After: "a/1"}
}

func newIndex(t *testing.T, engine Engine) *Index {
	t.Helper()
	idx, err := New(schema(), engine)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func TestSchemaAndBatch(t *testing.T) {
	ctx := context.Background()
	var writes int
	engine := testEngine{apply: func(changes []Change) error {
		writes += len(changes)
		return nil
	}}
	s := schema()
	s.Filters[0] = "title"
	if _, err := New(s, engine); err != ErrInvalid {
		t.Fatal("duplicate field accepted")
	}
	s = schema()
	idx, err := New(s, engine)
	if err != nil {
		t.Fatal(err)
	}
	s.Text[0] = "private"
	upsert := Change{ID: "a/1", Revision: "r1", Text: map[string]string{"title": "news"}}
	remove := Change{ID: "a/1", Delete: true}
	for _, bad := range []Change{
		{}, {ID: "a/1"}, {ID: "a/1", Revision: "r1", Text: map[string]string{"private": "x"}},
		{ID: "a/1", Delete: true, Filters: map[string]string{"private": "x"}},
	} {
		if err := idx.Apply(ctx, []Change{upsert, bad}); err != ErrInvalid {
			t.Fatal("invalid batch accepted")
		}
	}
	batch := make([]Change, 101)
	for n := range batch {
		batch[n] = remove
	}
	if err := idx.Apply(ctx, batch); err != ErrInvalid || writes != 0 {
		t.Fatal("invalid batch reached engine")
	}
	if err := idx.Apply(ctx, []Change{upsert, remove}); err != nil || writes != 2 {
		t.Fatal("valid changes rejected", err)
	}
}

func TestCursorRoundTrip(t *testing.T) {
	ctx := context.Background()
	shared := []Match{match()}
	calls := 0
	engine := testEngine{search: func(q Request) []Match {
		calls++
		if q.After == "" {
			return shared
		}
		if q.After != "a/1" {
			t.Fatal("engine position changed")
		}
		return nil
	}}
	idx := newIndex(t, engine)
	q := firstPage()
	hits, snapshot, err := idx.Search(ctx, "editor/a", q, "")
	if err != nil || len(hits) != 1 || snapshot == "" || shared[0] != match() {
		t.Fatal("bad first page or engine result mutated", err)
	}
	q.After = hits[0].After
	hits, next, err := idx.Search(ctx, "editor/a", q, snapshot)
	if err != nil || len(hits) != 0 || next != snapshot {
		t.Fatal("cannot resume", err)
	}
	_, other, err := idx.Search(ctx, "editor/a", firstPage(), "")
	if err != nil || other == snapshot {
		t.Fatal("expected independent snapshot")
	}
	expectExpired := func(index *Index, q Request, scope, token string) {
		t.Helper()
		hits, next, err := index.Search(ctx, scope, q, token)
		if err != ErrExpired || hits != nil || next != "" {
			t.Fatal("incompatible cursor accepted", err)
		}
	}
	expectExpired(idx, q, "editor/b", snapshot)
	expectExpired(idx, q, "editor/a", "")
	expectExpired(idx, q, "editor/a", other)
	expectExpired(idx, q, "editor/a", "AA")
	expectExpired(newIndex(t, engine), q, "editor/a", snapshot)
	for _, mutate := range []func(*Request){
		func(r *Request) { r.Text = "other" },
		func(r *Request) { r.Filters = map[string]string{"tenant": "b"} },
		func(r *Request) { r.From = 1 },
		func(r *Request) { r.Until = 2 },
		func(r *Request) { r.Limit++ },
		func(r *Request) { r.After = "AA" },
	} {
		changed := q
		mutate(&changed)
		expectExpired(idx, changed, "editor/a", snapshot)
	}
	binding, _ := json.Marshal([]any{uint64(0), "editor/a", firstPage()})
	expired, err := idx.seal(binding, "1")
	if err != nil {
		t.Fatal(err)
	}
	expectExpired(idx, firstPage(), "editor/a", expired)
	if calls != 3 {
		t.Fatal("invalid cursor reached engine")
	}
}

func TestWriteInvalidatesReaders(t *testing.T) {
	for _, writeErr := range []error{nil, errors.New("partial write")} {
		ctx := context.Background()
		read, release := make(chan struct{}), make(chan struct{})
		writing, finish := make(chan struct{}), make(chan struct{})
		idx := newIndex(t, testEngine{
			search: func(q Request) []Match {
				if q.After != "" {
					close(read)
					<-release
				}
				return []Match{match()}
			},
			apply: func([]Change) error {
				close(writing)
				<-finish
				return writeErr
			},
		})
		q := firstPage()
		page, snapshot, err := idx.Search(ctx, "editor/a", q, "")
		if err != nil || len(page) != 1 {
			t.Fatal("first page", err)
		}
		q.After = page[0].After
		reader, writer := make(chan error, 1), make(chan error, 1)
		go func() {
			_, _, err := idx.Search(ctx, "editor/a", q, snapshot)
			reader <- err
		}()
		<-read
		batch := []Change{{ID: "a/1", Delete: true}}
		go func() { writer <- idx.Apply(ctx, batch) }()
		<-writing
		if err := idx.Apply(ctx, batch); err != ErrInvalid {
			t.Error("concurrent writer accepted")
		}
		if _, _, err := idx.Search(ctx, "editor/a", firstPage(), ""); err != ErrExpired {
			t.Error("read during write")
		}
		close(finish)
		if err := <-writer; err != writeErr {
			t.Error("write error lost")
		}
		close(release)
		if err := <-reader; err != ErrExpired {
			t.Error("read spanning write accepted")
		}
		if _, _, err := idx.Search(ctx, "editor/a", q, snapshot); err != ErrExpired {
			t.Fatal("snapshot survived write")
		}
		if _, _, err := idx.Search(ctx, "editor/a", firstPage(), ""); err != nil {
			t.Fatal("cannot restart after write", err)
		}
	}
}

func TestConcurrentReaders(t *testing.T) {
	shared := []Match{match()}
	idx := newIndex(t, testEngine{search: func(Request) []Match { return shared }})
	var wg sync.WaitGroup
	for n := 0; n < 16; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hits, _, err := idx.Search(context.Background(), "editor/a", firstPage(), "")
			if err != nil || len(hits) != 1 || hits[0].After == "a/1" {
				t.Error("bad page", err)
			}
		}()
	}
	wg.Wait()
	if shared[0] != match() {
		t.Fatal("mutated shared engine results")
	}
}

func TestInvalidSearchAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	idx := newIndex(t, testEngine{})
	for _, q := range []Request{
		{}, {Limit: 101}, {Limit: 1, Text: "\xff"},
		{Limit: 1, Filters: map[string]string{"tenant": "\xff"}},
		{Limit: 1, Filters: map[string]string{"private": "x"}},
		{Limit: 1, After: strings.Repeat("a", 1537)},
	} {
		if _, _, err := idx.Search(ctx, "editor/a", q, ""); err != ErrInvalid {
			t.Fatal("invalid query accepted")
		}
	}
	for _, invalid := range [][]Match{
		{match(), match()}, {{}},
		{{ID: "a/1", Revision: "r1", Field: "private", End: 4, After: "a/1"}},
		{{ID: "a/1", Revision: "r1", Field: "title", End: 4, After: strings.Repeat("a", 1025)}},
	} {
		bad := newIndex(t, testEngine{search: func(Request) []Match { return invalid }})
		if _, _, err := bad.Search(ctx, "editor/a", firstPage(), ""); err != ErrInvalid {
			t.Fatal("invalid engine results accepted")
		}
	}
	late := newIndex(t, testEngine{search: func(Request) []Match {
		cancel()
		return []Match{match()}
	}})
	if _, _, err := late.Search(ctx, "editor/a", firstPage(), ""); err != context.Canceled {
		t.Fatal("late result accepted")
	}
	if err := idx.Apply(ctx, []Change{{ID: "a/1", Delete: true}}); err != context.Canceled {
		t.Fatal("cancelled write accepted")
	}
	if _, _, err := idx.Search(ctx, "editor/a", firstPage(), ""); err != context.Canceled {
		t.Fatal("cancelled search accepted")
	}
}
