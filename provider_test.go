// Copyright Nivorbit
// SPDX-License-Identifier: Apache-2.0

package httppollprovider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"
	"go.uber.org/zap"
)

func newTestProvider(t *testing.T) confmap.Provider {
	t.Helper()
	p := NewFactory().Create(confmap.ProviderSettings{Logger: zap.NewNop()})
	t.Cleanup(func() { require.NoError(t, p.Shutdown(context.Background())) })
	return p
}

// pollURI rewrites an httptest server URL (http://127.0.0.1:PORT) into a
// httppoll:// URI with the given extra query string.
func pollURI(t *testing.T, srv *httptest.Server, query string) string {
	t.Helper()
	uri := strings.Replace(srv.URL, "http://", SchemeName+"://", 1)
	if query != "" {
		uri += "?" + query
	}
	return uri
}

func TestRetrieveReturnsInitialYAML(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("- name: probabilistic-policy\n  type: probabilistic\n"))
	}))
	defer srv.Close()

	p := newTestProvider(t)
	ret, err := p.Retrieve(context.Background(), pollURI(t, srv, ""), nil)
	require.NoError(t, err)

	raw, err := ret.AsRaw()
	require.NoError(t, err)
	policies, ok := raw.([]any)
	require.True(t, ok, "expected a YAML list, got %T", raw)
	require.Len(t, policies, 1)
}

func TestPollTriggersWatcherOnChange(t *testing.T) {
	var version atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if version.Load() == 0 {
			_, _ = w.Write([]byte("a: 1\n"))
		} else {
			_, _ = w.Write([]byte("a: 2\n"))
		}
	}))
	defer srv.Close()

	p := newTestProvider(t)
	changed := make(chan struct{}, 1)
	watcher := func(_ *confmap.ChangeEvent) { changed <- struct{}{} }

	_, err := p.Retrieve(context.Background(), pollURI(t, srv, "interval=1s"), watcher)
	require.NoError(t, err)

	// Unchanged content must not fire the watcher.
	select {
	case <-changed:
		t.Fatal("watcher fired without a content change")
	case <-time.After(1500 * time.Millisecond):
	}

	version.Store(1)
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher did not fire after content change")
	}
}

func TestPollSurvivesTransientServerError(t *testing.T) {
	var failing atomic.Bool
	var content atomic.Value
	content.Store("a: 1\n")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failing.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte(content.Load().(string)))
	}))
	defer srv.Close()

	p := newTestProvider(t)
	changed := make(chan struct{}, 1)
	_, err := p.Retrieve(context.Background(), pollURI(t, srv, "interval=1s"), func(_ *confmap.ChangeEvent) {
		changed <- struct{}{}
	})
	require.NoError(t, err)

	// Outage: polls fail, watcher must stay silent (last good config kept).
	failing.Store(true)
	select {
	case <-changed:
		t.Fatal("watcher fired during server outage")
	case <-time.After(1500 * time.Millisecond):
	}

	// Recovery with NEW content: watcher must fire.
	content.Store("a: 2\n")
	failing.Store(false)
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher did not fire after recovery with changed content")
	}
}

func TestBearerTokenFromEnv(t *testing.T) {
	var gotAuth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte("a: 1\n"))
	}))
	defer srv.Close()

	t.Setenv("ORBTRACE_TEST_TOKEN", "s3cret")
	p := newTestProvider(t)
	_, err := p.Retrieve(context.Background(), pollURI(t, srv, "auth_env=ORBTRACE_TEST_TOKEN"), nil)
	require.NoError(t, err)
	assert.Equal(t, "Bearer s3cret", gotAuth.Load())
}

func TestAuthEnvMissingFails(t *testing.T) {
	p := newTestProvider(t)
	_, err := p.Retrieve(context.Background(), SchemeName+"://localhost:1/x?auth_env=ORBTRACE_DOES_NOT_EXIST", nil)
	require.ErrorContains(t, err, "auth_env")
}

func TestControlParamsStrippedFromRequest(t *testing.T) {
	var gotQuery atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery.Store(r.URL.RawQuery)
		_, _ = w.Write([]byte("a: 1\n"))
	}))
	defer srv.Close()

	p := newTestProvider(t)
	_, err := p.Retrieve(context.Background(), pollURI(t, srv, "interval=1m&timeout=5s&keep=me"), nil)
	require.NoError(t, err)
	assert.Equal(t, "keep=me", gotQuery.Load())
}

func TestWrongSchemeRejected(t *testing.T) {
	p := newTestProvider(t)
	_, err := p.Retrieve(context.Background(), "http://localhost/x", nil)
	require.ErrorContains(t, err, SchemeName+"://")
}

func TestInitialFetchFailureFailsRetrieve(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	p := newTestProvider(t)
	_, err := p.Retrieve(context.Background(), pollURI(t, srv, ""), nil)
	require.ErrorContains(t, err, "401")
}

func TestShutdownStopsPolling(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte("a: 1\n"))
	}))
	defer srv.Close()

	p := NewFactory().Create(confmap.ProviderSettings{Logger: zap.NewNop()})
	_, err := p.Retrieve(context.Background(), pollURI(t, srv, "interval=1s"), func(_ *confmap.ChangeEvent) {})
	require.NoError(t, err)
	require.NoError(t, p.Shutdown(context.Background()))

	settled := hits.Load()
	time.Sleep(2500 * time.Millisecond)
	assert.Equal(t, settled, hits.Load(), "poll loop kept running after Shutdown")
}
