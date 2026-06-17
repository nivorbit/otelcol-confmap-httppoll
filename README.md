# otelcol-confmap-httppoll

An OpenTelemetry Collector [confmap provider](https://github.com/open-telemetry/opentelemetry-collector/blob/main/confmap/README.md)
that fetches a config fragment over HTTP(S) and **re-fetches it on a fixed
interval**, hot-reloading the Collector when the content changes.

## Why

The Collector's built-in `http`/`https` confmap providers fetch their URI
exactly **once at startup** and explicitly ignore the `WatcherFunc` reload
hook — a remote fragment (e.g. a dynamically computed `tail_sampling`
policy list) silently goes stale. Periodic remote config is expected to be
implemented as a custom provider (see
[opentelemetry-collector#12115](https://github.com/open-telemetry/opentelemetry-collector/issues/12115));
this module is that provider.

## Usage

```yaml
processors:
  tail_sampling:
    decision_wait: 10s
    num_traces: 50000
    policies: ${httppoll://policy-server:8090/api/sampling/policy.yaml?interval=5m&auth_env=POLICY_TOKEN}
```

| Query param | Default | Meaning |
|---|---|---|
| `interval`  | `5m`  | Poll cadence (Go duration). Clamped to ≥ 1s; < 10s logs a warning (tests only). |
| `timeout`   | `10s` | Per-request timeout. |
| `auth_env`  | —     | Name of an env var holding a bearer token; sent as `Authorization: Bearer <value>`. The URI never contains the secret. |
| `tls`       | `false` | `true` fetches over `https`. |

Control params are stripped before the request is sent; any other query
params are forwarded to the server.

## Semantics

- The **initial fetch is synchronous** inside `Retrieve`; failure fails
  config resolution (same contract as the upstream `http` provider).
- A background loop re-fetches every `interval`. **Fetch errors keep the
  last good config** — an outage of the policy server never restarts the
  pipeline or takes the Collector down.
- When fetched bytes differ from the baseline, the watcher fires **once**
  and the Collector re-resolves its config (in-process reload).
- A reload restarts the affected pipelines — pair this provider with a
  server that renders **byte-identical output for an unchanged logical
  config**, so reloads only happen on real changes.

## Building it into a Collector

Confmap providers are compiled in. Add to your
[OCB](https://github.com/open-telemetry/opentelemetry-collector/tree/main/cmd/builder)
manifest — note that specifying `providers:` **replaces** the default list,
so keep the five upstream defaults:

```yaml
providers:
  - gomod: go.opentelemetry.io/collector/confmap/provider/envprovider v1.57.0
  - gomod: go.opentelemetry.io/collector/confmap/provider/fileprovider v1.57.0
  - gomod: go.opentelemetry.io/collector/confmap/provider/httpprovider v1.57.0
  - gomod: go.opentelemetry.io/collector/confmap/provider/httpsprovider v1.57.0
  - gomod: go.opentelemetry.io/collector/confmap/provider/yamlprovider v1.57.0
  - gomod: github.com/nivorbit/otelcol-confmap-httppoll v0.1.0
```

Version compatibility: built and tested against
`go.opentelemetry.io/collector/confmap v1.57.0` (Collector v0.151.0).

## License

Apache-2.0. Maintained by [Nivorbit](https://nivorbit.com) for
[Orbtrace](https://orbtrace.com); contributions welcome. We are happy to
upstream this if the Collector maintainers want it.
