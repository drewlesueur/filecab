package filecabsearch_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/drewlesueur/filecab"
	"github.com/drewlesueur/filecab/filecabsearch"
)

// Synthetic, isolated fixture. Only a tenant's editor may search its drafts.
// The fixture engine just records adapter calls and returns a labelled hit.
type draftFixture struct {
	docs map[string]filecabsearch.Change
}

func (f draftFixture) Apply(_ context.Context, changes []filecabsearch.Change) error {
	for _, c := range changes {
		if c.Delete {
			delete(f.docs, c.ID)
		} else {
			f.docs[c.ID] = c
		}
	}
	return nil
}

func (f draftFixture) Search(_ context.Context, q filecabsearch.Request) ([]filecabsearch.Match, error) {
	doc := f.docs["drafts/"+q.Filters["tenant"]+"/7"]
	if doc.ID == "" || q.After != "" || !strings.HasPrefix(doc.Text["subject"], q.Text) {
		return nil, nil
	}
	return []filecabsearch.Match{{ID: doc.ID, Revision: doc.Revision, Field: "subject", Start: 0, End: len(q.Text), After: doc.ID}}, nil
}

func TestAtomicDraftCollection(t *testing.T) {
	ctx := context.Background()
	fc := filecab.New(filepath.Join(t.TempDir(), "filecab"))
	engine := draftFixture{docs: make(map[string]filecabsearch.Change)}
	index, err := filecabsearch.New(filecabsearch.Schema{
		Collection: "drafts", Version: "1", Text: []string{"subject"}, Filters: []string{"tenant"},
	}, engine)
	if err != nil {
		t.Fatal(err)
	}
	type draft struct { Tenant, Subject, Private string }
	replace := func(tenant, subject string) {
		data, _ := json.Marshal(draft{tenant, subject, "exclude"})
		temp := "drafts/"+tenant+"/7/.temporary.txt"
		if err := fc.Save(map[string]string{"id":temp, "data":string(data)}, &filecab.Options{NoHistory: true}); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(fc.RootDir, "drafts", tenant, "7")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(fc.RootDir, temp), filepath.Join(dir, "record.txt")); err != nil {
			t.Fatal(err)
		}
	}
	load := func(tenant string) filecabsearch.Change {
		id := "drafts/"+tenant+"/7"
		r, err := fc.LoadRecord(id)
		if err != nil {
			t.Fatal(err)
		}
		var d draft
		if json.Unmarshal([]byte(r["data"]), &d) != nil || d.Tenant != tenant {
			t.Fatal("wrong draft owner")
		}
		return filecabsearch.Change{ID: id, Revision: fmt.Sprintf("%x",sha256.Sum256([]byte(r["data"]))),
			Text: map[string]string{"subject":d.Subject}, Filters: map[string]string{"tenant":tenant}}
	}
	// The trusted fixture roster supplies tenants and IDs, never the
	// temporary record ID, historical data, or a browser-supplied path.
	for _, tenant := range []string{"east", "west"} {
		replace(tenant, "plan "+tenant)
		if err := index.Apply(ctx, []filecabsearch.Change{load(tenant)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(engine.docs) != 2 {
		t.Fatal("duplicate local IDs collided")
	}
	tenant := "east"
	request := filecabsearch.Request{Text: "plan", Filters: map[string]string{"tenant":tenant}, Limit: 10}
	hits, snapshot, err := index.Search(ctx, "editor/"+tenant, request, "")
	if err != nil || len(hits) != 1 || hits[0].ID != "drafts/east/7" || strings.Contains(hits[0].After, hits[0].ID) {
		t.Fatal("incorrect tenant page", err)
	}
	request.After = hits[0].After
	if _, _, err := index.Search(ctx, "editor/west", request, snapshot); err != filecabsearch.ErrExpired {
		t.Fatal("cross-tenant cursor accepted")
	}
	visible := func(editor string) bool {
		if editor != tenant { return false }
		current := load(tenant)
		return current.ID == hits[0].ID && current.Revision == hits[0].Revision
	}
	if !visible("east") || visible("west") || visible("") {
		t.Fatal("unexpected draft access")
	}
	replace(tenant, "revised")
	if visible("east") {
		t.Fatal("stale draft")
	}
	change := load(tenant)
	if err := index.Apply(ctx, []filecabsearch.Change{change}); err != nil {
		t.Fatal(err)
	}
	request.After = ""
	if page, _, err := index.Search(ctx, "editor/east", request, ""); err != nil || len(page) != 0 {
		t.Fatal("old text still matches after reindex", err)
	}
	request.Text = "revised"
	if page, _, err := index.Search(ctx, "editor/east", request, ""); err != nil ||
		len(page) != 1 || page[0].Revision != change.Revision {
		t.Fatal("new text missing after reindex", err)
	}
	// Only issue a deletion after the trusted source confirms it.
	if err := fc.HardDelete(change.ID); err != nil {
		t.Fatal(err)
	}
	remove := filecabsearch.Change{ID: change.ID, Delete: true}
	for n := 0; n < 2; n++ {
		if err := index.Apply(ctx, []filecabsearch.Change{remove}); err != nil {
			t.Fatal(err)
		}
	}
	if len(engine.docs) != 1 || engine.docs["drafts/west/7"].ID == "" {
		t.Fatal("deletion crossed tenants")
	}
	change.Text["private"] = "exclude"
	if index.Apply(ctx, []filecabsearch.Change{change}) != filecabsearch.ErrInvalid {
		t.Fatal("undeclared field")
	}
}
