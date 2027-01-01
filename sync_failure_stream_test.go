package main

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"
)

// failSync makes the next sync of a backend fail while its streams keep working.
func failSync(t *testing.T, g *Gateway, f *fakeBackend) {
	t.Helper()
	f.mu.Lock()
	f.failPrograms = 503
	f.mu.Unlock()
	g.Sync(context.Background())
}

// syncFailureURLs returns the service and channel stream URLs of the shared broadcast.
func syncFailureURLs(g *Gateway, base string) map[string]string {
	return map[string]string{
		"service": streamURL(base, 1000101),
		"channel": base + "/api/channels/GR/" + g.channelName(g.config.Backends[0], "27") + "/stream",
	}
}

func streamStatus(t *testing.T, method, url string) int {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := testClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if method == "GET" && resp.StatusCode == 200 {
		if _, err := io.ReadFull(resp.Body, make([]byte, len("transport-stream"))); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode
}

// wantStream checks that HEAD and GET agree on one status.
func wantStream(t *testing.T, g *Gateway, url string, status int) {
	t.Helper()
	wantStreamWithin(t, g, url, status, time.Now().Add(time.Hour))
}

// wantStreamWithin is wantStream for a result that depends on a cooldown.
func wantStreamWithin(t *testing.T, g *Gateway, url string, status int, until time.Time) {
	t.Helper()
	for _, method := range []string{"HEAD", "GET"} {
		withinCooldown(t, until, "before the "+method+" request")
		got := streamStatus(t, method, url)
		withinCooldown(t, until, "after the "+method+" response")
		if got != status {
			t.Fatalf("%s %s: HTTP %d, want %d", method, url, got, status)
		}
	}
	waitStreamsDrained(t, g)
}

func TestSoleSourceStreamsAfterSyncFailure(t *testing.T) {
	for _, kind := range []string{"service", "channel"} {
		t.Run(kind, func(t *testing.T) {
			a := newFake(t, 10, "only")
			g, s := gateway(t, a)
			failSync(t, g, a)
			wantStream(t, g, syncFailureURLs(g, s.URL)[kind], 200)
			if got := a.streamCalls.Load(); got != 1 {
				t.Fatalf("upstream calls = %d, want 1", got)
			}
		})
	}
}

// A failed sync alone is a last resort: while a healthy source is usable the
// other is not tried, even though the healthy one fails.
func TestSyncFailedSourceIsNotTriedWhileAnotherIsUsable(t *testing.T) {
	for _, kind := range []string{"service", "channel"} {
		t.Run(kind, func(t *testing.T) {
			a, b := newFake(t, 10, "primary"), newFake(t, 10, "backup")
			g, s := sharedDomainGateway(t, "upstream", a, b)
			failSync(t, g, a)
			b.mu.Lock()
			b.streamStatus = 503
			b.mu.Unlock()
			url := syncFailureURLs(g, s.URL)[kind]
			if got := streamStatus(t, "HEAD", url); got != 200 {
				t.Fatalf("HEAD: HTTP %d, want 200", got)
			}
			if got := streamStatus(t, "GET", url); got != 503 {
				t.Fatalf("GET: HTTP %d, want 503", got)
			}
			if a.streamCalls.Load() != 0 || b.streamCalls.Load() != 1 {
				t.Fatalf("upstream calls = %d/%d, want 0/1", a.streamCalls.Load(), b.streamCalls.Load())
			}
		})
	}
}

func TestSyncFailedSourceRespectsKeyCooldown(t *testing.T) {
	for _, kind := range []string{"service", "channel"} {
		t.Run(kind, func(t *testing.T) {
			a := newFake(t, 10, "only")
			g, s := gateway(t, a)
			failSync(t, g, a)
			// The first attempt hits a tuner shortage, which cools this key down.
			a.mu.Lock()
			a.streamStatus = 503
			a.mu.Unlock()
			url := syncFailureURLs(g, s.URL)[kind]
			if got := streamStatus(t, "GET", url); got != 503 {
				t.Fatalf("GET: HTTP %d, want 503", got)
			}
			waitStreamsDrained(t, g)
			a.mu.Lock()
			a.streamStatus = 0
			a.mu.Unlock()
			var until time.Time
			g.mu.RLock()
			for _, v := range g.backends[0].blockedServices {
				until = v
			}
			for _, v := range g.backends[0].blockedChannels {
				until = v
			}
			g.mu.RUnlock()
			wantStreamWithin(t, g, url, 503, until)
			if got := a.streamCalls.Load(); got != 1 {
				t.Fatalf("upstream calls = %d, want only the first attempt", got)
			}
		})
	}
}

// A request holding sources that expire before the attempt gets 503; a request
// arriving after the expiry no longer finds the service or channel at all.
func TestSyncFailedSourceIsNotTriedPastMaxStale(t *testing.T) {
	for _, kind := range []string{"service", "channel"} {
		t.Run(kind, func(t *testing.T) {
			a := newFake(t, 10, "only")
			g, s := gateway(t, a)
			failSync(t, g, a)
			expire := func(b *backend) { b.updated = time.Now().Add(-2 * time.Minute) }
			g.mu.Lock()
			expire(&g.backends[0])
			g.mu.Unlock()
			url := syncFailureURLs(g, s.URL)[kind]
			wantStream(t, g, url, 503)
			changeBackend(g, 0, expire)
			wantStream(t, g, url, 404)
			if got := a.streamCalls.Load(); got != 0 {
				t.Fatalf("expired source was tried %d times", got)
			}
		})
	}
}

// With no normal candidate, a healthy source cooling as a whole backend goes
// before one whose sync failed, even while a running sync has not yet
// republished the catalog with the new order.
func TestRescueTriesHealthySourceFirst(t *testing.T) {
	a, b := newFake(t, 10, "primary"), newFake(t, 10, "backup")
	g, s := gateway(t, a, b)
	g.mu.Lock()
	g.backends[0].healthy = false
	g.mu.Unlock()
	g.block(1, 1000101, false, "test")
	g.mu.RLock()
	until := g.backends[1].blockedUntil
	g.mu.RUnlock()
	wantStreamWithin(t, g, streamURL(s.URL, 1000101), 200, until)
	if a.streamCalls.Load() != 0 || b.streamCalls.Load() != 1 {
		t.Fatalf("upstream calls = %d/%d, want 0/1", a.streamCalls.Load(), b.streamCalls.Load())
	}
}
