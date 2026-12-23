package blobs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// A refusal halves the size; a run of sends that went through grows it
// back, up to the caller's max, where none is learned any more.
func TestLimitHalvesAndGrowsBack(t *testing.T) {
	var l Limit
	const max = 1 << 20
	if c := l.Cap(max); c != max {
		t.Fatalf("no size learned: %d, want %d", c, max)
	}
	if now, smaller := l.Refused(max); !smaller || now != max/2 || l.Cap(max) != max/2 {
		t.Fatalf("one refusal: %d %v, cap %d", now, smaller, l.Cap(max))
	}
	for range limitGrowFrom - 1 {
		l.Went(max, l.Cap(max))
	}
	if c := l.Cap(max); c != max/2 {
		t.Fatalf("before a run went through: %d, want %d", c, max/2)
	}
	l.Went(max, l.Cap(max))
	if c := l.Cap(max); c != max {
		t.Fatalf("after a run went through: %d, want %d", c, max)
	}
}

// Behind a real limit, a refusal comes once in a run that grows longer each
// time: over 10,000 sends, a few dozen refusals, never one on every try.
func TestLimitBehindARealLimitRefusesRarely(t *testing.T) {
	var l Limit
	const max, real = 8 << 20, 300 << 10
	refused := 0
	for range 10000 {
		if c := l.Cap(max); c > real {
			l.Refused(c)
			refused++
			continue
		}
		l.Went(max, l.Cap(max))
	}
	if refused > 40 {
		t.Fatalf("%d refusals in 10,000 sends behind a real limit", refused)
	}
	if c := l.Cap(max); c > real {
		t.Fatalf("the size is %d, past the real limit %d", c, real)
	}
}

// A pack a proxy refuses as too large (an unmarked 413) goes again in
// halves, down to one blob, every blob arrives, and the size learned makes
// the next packs smaller. A blob alone that the proxy refuses stays
// refused. (Before: the pack was no answer, and the turn's changes were
// not kept.)
func TestAPackAProxyRefusesGoesInHalves(t *testing.T) {
	ctx := context.Background()
	server, _ := Open(t.TempDir())
	var packs, refused atomic.Int64
	mux := http.NewServeMux()
	packRoutes(mux, server, &packs)
	mux.HandleFunc("POST /api/v0/runner/blobs", func(w http.ResponseWriter, r *http.Request) {
		var req MissingRequest
		_ = jsonDecode(r.Body, &req)
		m, _ := server.Missing(ctx, req.Hashes)
		jsonWrite(w, MissingReply{Missing: m})
	})
	mux.HandleFunc("PUT /api/v0/runner/blobs/{h}", func(w http.ResponseWriter, r *http.Request) {
		if err := server.Put(ctx, r.PathValue("h"), r.Body); err != nil {
			w.WriteHeader(400)
			return
		}
		w.WriteHeader(204)
	})
	const limit = 100 << 10
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > limit {
			refused.Add(1)
			io.Copy(io.Discard, r.Body)
			http.Error(w, "413 Request Entity Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer srv.Close()
	lim := &Limit{}
	c := Client{URL: srv.URL, Token: "t", Answered: func(http.Header) bool { return false }, Limit: lim}
	from, _ := Open(t.TempDir())
	var hs []string
	for i := range 200 {
		h, err := from.PutBytes(bytes.Repeat([]byte(fmt.Sprintf("file %d\n", i)), 500))
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
	}
	if err := Copy(ctx, from, c, hs); err != nil {
		t.Fatalf("the packs: %v (the proxy refused %d)", err, refused.Load())
	}
	for _, h := range hs {
		if !server.Has(h) {
			t.Fatalf("%s not sent", h)
		}
	}
	// Learned: the next packs are smaller than PackBytes. (After a run that
	// went through it may have grown back past the limit once, Limit.Went.)
	if got := lim.Cap(PackBytes); got > 2*limit {
		t.Fatalf("packs hold up to %d bytes after the proxy's 413s, want a size near %d learned", got, limit)
	}
	alone, _ := from.PutBytes(bytes.Repeat([]byte("a"), 2*limit))
	if err := Copy(ctx, from, c, []string{alone}); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("a blob alone too big for the proxy: %v, want ErrBodyTooLarge", err)
	}
}

// Sends far below the learned size say nothing of the limit: a run of them
// does not grow it, and a run of sends of at least half of it does.
// (Fable on f094287c: small batches grew the size back to a limit they
// never tried.)
func TestSendsFarBelowTheLearnedSizeDoNotGrowIt(t *testing.T) {
	var l Limit
	const max = 8 << 20
	l.Refused(1 << 20)
	learned := l.Cap(max)
	for range 10 * limitGrowFrom {
		l.Went(max, 4<<10)
	}
	if c := l.Cap(max); c != learned {
		t.Fatalf("after small sends the size is %d, want %d", c, learned)
	}
	for range limitGrowFrom {
		l.Went(max, learned/2)
	}
	if c := l.Cap(max); c != 2*learned {
		t.Fatalf("after sends of half the size, it is %d, want %d", c, 2*learned)
	}
}
