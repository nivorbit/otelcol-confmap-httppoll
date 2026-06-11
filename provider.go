// Copyright Nivorbit
// SPDX-License-Identifier: Apache-2.0

// Package httppollprovider implements an OpenTelemetry Collector confmap
// provider that fetches a config fragment over HTTP(S) and re-fetches it
// on a fixed interval, triggering a config reload when the content changes.
//
// The upstream `http`/`https` confmap providers fetch their URI exactly
// once at startup and explicitly ignore the WatcherFunc hook, so a remote
// fragment such as a sampling-policy list silently goes stale. This
// provider exists to close that gap (see open-telemetry/opentelemetry-
// collector issue #12115 — periodic remote config is expected to be done
// by a custom provider exactly like this one).
//
// URI format:
//
//	${httppoll://host:port/path?interval=5m&auth_env=TOKEN_ENV_NAME&tls=true}
//
// Control query parameters (stripped before the request is sent):
//
//	interval  poll cadence (Go duration, default 5m, clamped to >= 1s;
//	          values < 10s log a warning — meant for tests only)
//	timeout   per-request timeout (Go duration, default 10s)
//	auth_env  name of an environment variable holding a bearer token;
//	          when set and non-empty, requests carry
//	          "Authorization: Bearer <value>"
//	tls       "true" to fetch over https (default plain http)
//
// Behavior:
//   - The initial fetch happens synchronously inside Retrieve; a failure
//     fails config resolution (same contract as the upstream provider).
//   - A background loop then re-fetches every `interval`. Fetch errors are
//     logged and the last good config stays in effect (no reload storm).
//   - When the fetched bytes differ from the baseline, the WatcherFunc is
//     invoked once and the loop exits; the Collector re-resolves its
//     config, which calls Retrieve again and starts a fresh loop.
//
// Pair this with a server that renders byte-identical output for an
// unchanged logical config, so reloads only happen on real changes.
package httppollprovider

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/confmap"
	"go.uber.org/zap"
)

const (
	// SchemeName is the URI scheme this provider registers.
	SchemeName = "httppoll"

	defaultInterval = 5 * time.Minute
	minInterval     = 1 * time.Second
	warnInterval    = 10 * time.Second
	defaultTimeout  = 10 * time.Second
	maxBodyBytes    = 16 << 20 // 16 MiB safety cap, mirrors generous upstream behavior
)

type provider struct {
	logger *zap.Logger
	client *http.Client

	mu      sync.Mutex
	cancels map[string]context.CancelFunc // active poll loop per URI
	wg      sync.WaitGroup
}

// NewFactory returns the confmap.ProviderFactory for the httppoll scheme.
func NewFactory() confmap.ProviderFactory {
	return confmap.NewProviderFactory(newProvider)
}

func newProvider(set confmap.ProviderSettings) confmap.Provider {
	logger := set.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	return &provider{
		logger:  logger,
		client:  &http.Client{},
		cancels: map[string]context.CancelFunc{},
	}
}

func (p *provider) Scheme() string { return SchemeName }

type pollTarget struct {
	url      string
	interval time.Duration
	timeout  time.Duration
	// authHeader is the resolved "Bearer <token>" value, empty when auth
	// is not configured. The env var is read once per Retrieve.
	authHeader string
}

func (p *provider) Retrieve(ctx context.Context, uri string, watcher confmap.WatcherFunc) (*confmap.Retrieved, error) {
	target, err := p.parseURI(uri)
	if err != nil {
		return nil, err
	}

	fetchCtx, cancel := context.WithTimeout(ctx, target.timeout)
	defer cancel()
	body, err := p.fetch(fetchCtx, target)
	if err != nil {
		return nil, fmt.Errorf("httppoll: initial fetch of %q failed: %w", target.url, err)
	}

	// A Retrieve for a URI supersedes any loop started by a previous
	// resolution round for the same URI.
	p.stopLoop(uri)

	if watcher != nil {
		loopCtx, loopCancel := context.WithCancel(context.Background())
		p.mu.Lock()
		p.cancels[uri] = loopCancel
		p.mu.Unlock()

		baseline := sha256.Sum256(body)
		p.wg.Add(1)
		go p.poll(loopCtx, target, baseline, watcher)
	}

	return confmap.NewRetrievedFromYAML(body)
}

func (p *provider) poll(ctx context.Context, target pollTarget, baseline [sha256.Size]byte, watcher confmap.WatcherFunc) {
	defer p.wg.Done()
	ticker := time.NewTicker(target.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fetchCtx, cancel := context.WithTimeout(ctx, target.timeout)
			body, err := p.fetch(fetchCtx, target)
			cancel()
			if err != nil {
				// Keep the last good config; a transient server outage
				// must not take the pipeline down or trigger reloads.
				p.logger.Warn("httppoll: poll failed, keeping last good config",
					zap.String("url", target.url), zap.Error(err))
				continue
			}
			if sha256.Sum256(body) != baseline {
				p.logger.Info("httppoll: remote config changed, triggering reload",
					zap.String("url", target.url))
				watcher(&confmap.ChangeEvent{})
				return // the Collector re-resolves and calls Retrieve again
			}
		}
	}
}

func (p *provider) fetch(ctx context.Context, target pollTarget) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.url, nil)
	if err != nil {
		return nil, err
	}
	if target.authHeader != "" {
		req.Header.Set("Authorization", target.authHeader)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBodyBytes {
		return nil, fmt.Errorf("response exceeds %d bytes", maxBodyBytes)
	}
	return body, nil
}

func (p *provider) parseURI(uri string) (pollTarget, error) {
	if !strings.HasPrefix(uri, SchemeName+"://") {
		return pollTarget{}, fmt.Errorf("httppoll: uri %q does not start with %s://", uri, SchemeName)
	}
	u, err := url.Parse(uri)
	if err != nil {
		return pollTarget{}, fmt.Errorf("httppoll: invalid uri %q: %w", uri, err)
	}

	q := u.Query()
	target := pollTarget{interval: defaultInterval, timeout: defaultTimeout}

	if v := q.Get("interval"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return pollTarget{}, fmt.Errorf("httppoll: invalid interval %q: %w", v, err)
		}
		if d < minInterval {
			d = minInterval
		}
		if d < warnInterval {
			p.logger.Warn("httppoll: interval below 10s is intended for tests only",
				zap.Duration("interval", d))
		}
		target.interval = d
	}
	if v := q.Get("timeout"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return pollTarget{}, fmt.Errorf("httppoll: invalid timeout %q: %w", v, err)
		}
		target.timeout = d
	}
	if name := q.Get("auth_env"); name != "" {
		token := os.Getenv(name)
		if token == "" {
			return pollTarget{}, fmt.Errorf("httppoll: auth_env %q is set but the environment variable is empty", name)
		}
		target.authHeader = "Bearer " + token
	}
	scheme := "http"
	if q.Get("tls") == "true" {
		scheme = "https"
	}

	for _, k := range []string{"interval", "timeout", "auth_env", "tls"} {
		q.Del(k)
	}
	u.RawQuery = q.Encode()
	u.Scheme = scheme
	if u.Host == "" {
		return pollTarget{}, errors.New("httppoll: uri has no host")
	}
	target.url = u.String()
	return target, nil
}

func (p *provider) stopLoop(uri string) {
	p.mu.Lock()
	if cancel, ok := p.cancels[uri]; ok {
		cancel()
		delete(p.cancels, uri)
	}
	p.mu.Unlock()
}

func (p *provider) Shutdown(context.Context) error {
	p.mu.Lock()
	for uri, cancel := range p.cancels {
		cancel()
		delete(p.cancels, uri)
	}
	p.mu.Unlock()
	p.wg.Wait()
	return nil
}
