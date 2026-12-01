<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Any REST API or dlt Source as Tables in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-dlt/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-dlt/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-dlt/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-dlt?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/dlt/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-dlt</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[dlt](https://dlthub.com) (data load tool, Apache-2.0) describes data sources as Python
generators called *resources*. This worker runs dlt sources from DuckDB and returns their
resources as typed tables, **without a pipeline or a destination**: the resources are
iterated directly and their items stream back as Arrow batches.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/dlt/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'dlt' AS dlt (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-dlt@v0.2.0 vgi-dlt-worker'
);

-- Count recently updated issues with a `dlt init github` verified source
SELECT count(*) AS issues
FROM dlt.main.read_resource(
  'github:github_reactions',
  'issues',
  path := '/srv/dlt_project',
  config := '{"owner": "dlt-hub", "name": "dlt"}'
)
WHERE updated_at >= TIMESTAMPTZ '2026-01-01';

-- Normalize a decimal type text the way a columns override reads it
SELECT dlt.main.column_type('decimal(18,2)') AS duckdb_type;

-- See what a nested API object becomes before reading the resource
SELECT dlt.main.infer_type(
  '{"user": {"login": "ada"}, "labels": ["bug"]}'
) AS duckdb_type;
```

## Secrets

```sql
CREATE SECRET name (TYPE dlt, CONFIG '<JSON object or TOML>', SCOPE 'dlt://...');
```

- `rest_api`: `CONFIG` is deep-merged into the REST config, typically
  `{"client": {"auth": {...}}}` (any dlt auth: bearer, api_key, http_basic, oauth2…). The
  scope path is `dlt://rest_api/<base_url without scheme>`.
- Module sources: `CONFIG` is read like dlt's `secrets.toml`
  (`[sources.<name>] access_token = "…"`), through an in-memory provider placed first in
  dlt's provider chain. The scope path is `dlt://<package>/<module>/<function>` (dots
  and the colon become `/`), so `SCOPE 'dlt://github'` covers every source in the `github`
  package and `SCOPE 'dlt://github/github_reactions'` one source.
- A secret without a scope applies to every source; `secret_name :=` picks one by name.
- The value is redacted in `duckdb_secrets()` and never written to a file, an environment
  variable, the scan cursor or an error message. dlt's own config lookup (environment
  variables, `.dlt/secrets.toml` in `path` and `~/.dlt`) still works as usual.

## Documentation

- **[Orchard: Query Any REST API or dlt Source as Tables](https://query.farm/products/orchard/connectors/dlt/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/dlt/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
