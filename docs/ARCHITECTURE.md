# Architecture: Document Ingestion & Structured Extraction Daemon

A long-running Rust (`tokio`) daemon that watches a directory, ingests documents as they
arrive, extracts structured data with a **local LLM (LM Studio)**, and stores polymorphic
records in **MongoDB**.

> **Status:** design document. No application code exists yet — this captures the architecture
> agreed during planning so it can be reviewed before any code is written. Build phases 1–4 are
> documented here for later, separate implementation work.

## Design goals

- **Reliability over speed.** The daemon must run for long stretches against messy, malformed,
  and half-corrupt files without crashing. Rust's `Result` forces every per-format failure path
  to be handled; a bad file fails *its own* document, never the process.
- **Typed where it matters, open where it has to be.** `serde` + `bson` keep the core fields
  strongly typed and indexable while the variable tail stays an open document.
- **Domain-agnostic.** The *domain* (resume, invoice, contract, …) is a pluggable leaf, not
  baked into the pipeline trunk. Changing the use case is a one-line change in `main.rs`.

## Settled decisions

| Decision | Choice | Why |
|---|---|---|
| Storage | MongoDB | Heterogeneous metadata across document types; a fixed relational schema would force sparse columns or constant migrations. |
| Identity (`_id`) | SHA-256 of file bytes | Unique per content, stable, present on every file; gives deduplication for free. A composite key (title + type) was rejected as non-unique. |
| Domain coupling | Pluggable `Domain` trait; resume = reference impl | "Not married to the resume idea" — keep the domain a leaf. |
| LLM runtime | LM Studio (OpenAI-compatible API) | What the user runs. `/v1/chat/completions` + `response_format` json_schema. |
| Dedup ordering | **Hash-first** | Hash raw bytes and check Mongo *before* the expensive extract + LLM stages; duplicates/no-op modifies cost one cheap lookup. |
| Startup behavior | **Watch-only** | React only to files arriving after start; ignore pre-existing files. |
| Variable-tail indexing | **Attribute pattern** | `extras_kv: [{k,v}]` + one compound index → the tail is queryable at launch. |
| Scope | Structured-field extraction + storage | Retrieval / embeddings / semantic search are out of scope (the record shape leaves room for a vector field later). |

## Data flow (one file, end to end)

```
file lands in watched dir
  │  (notify + debouncer; watch-only — pre-existing files ignored)
  ▼
1. WATCH      → FileEvent{ path }  pushed onto a bounded mpsc channel (backpressure)
  ▼
2. READ+HASH  read bytes once → sha256(bytes) = content_id; stat → size, modified, file_type
  ▼
3. DEDUP GATE find_one({_id: content_id}, {_id:1})        ◄── HASH-FIRST
     ├─ exists  → store.add_path(id, path)  ($addToSet)   → DONE  (no extract, no LLM)
     └─ new     → continue
  ▼
4. EXTRACT    Registry.for_path(path) → spawn_blocking(extract) → Extracted{ text, title }
                 (corrupt file → Err → log + drop THIS doc; daemon survives)
  ▼
5. LLM        LM Studio /v1/chat/completions with response_format json_schema → raw JSON
  ▼
6. VALIDATE   serde_json::from_value::<D::Core> ; non-core keys → extras
     ├─ ok  → continue
     └─ err → retry once (step 5 with a corrective nudge) → still bad → QUARANTINE
  ▼
7. STORE      upsert StoredDoc (on DuplicateKey → add_path instead)
```

The data changes shape at exactly three boundaries, each a concrete struct, so any one stage
can be swapped without touching the others:

- `RawFile` (bytes + fs metadata) — the only stage that touches disk.
- `Extracted` (text + embedded title) — the only stage that knows file formats.
- `StoredDoc` (typed core + open extras + metadata) — the only stage that knows Mongo.

Every stage returns `Result<_, IngestError>`. Per-document errors are logged/quarantined and
the worker moves on; only truly fatal errors (config invalid, Mongo permanently dead) stop the
daemon. **Hash-first** means duplicates and no-op modifies cost one cheap lookup, never a PDF
parse or LLM round-trip.

## The domain seam (the expensive-to-get-wrong boundary)

The pipeline is generic over `D: Domain`. A domain supplies exactly the typed core, the JSON
schema handed to the LLM, and its index spec — nothing else. No resume field name appears
anywhere in `watcher`, `extract`, `llm`, `pipeline`, or `store`.

```rust
pub trait Domain: Send + Sync + 'static {
    type Core: Serialize + DeserializeOwned + Send + Sync + 'static;
    fn collection(&self) -> &str;
    fn system_prompt(&self) -> &str;
    fn schema_name(&self) -> &str;
    fn json_schema(&self) -> serde_json::Value;   // given to LM Studio
    fn index_spec(&self) -> IndexSpec;            // core indexes + attribute-pattern toggle
}
```

`main.rs` is the *only* place a concrete domain is named (`ResumeDomain::new()`); switching the
use case is a one-line change. `domain/resume.rs` ships as a reference implementation,
deliberately a leaf module.

## Module layout

```
src/
  main.rs        // wiring: load config, pick domain D, run Pipeline<D>
  config.rs      // AppConfig via figment (toml + env): watch_dir, mongo_uri, llm_url, concurrency, timeouts
  error.rs       // IngestError (thiserror); classifies fatal vs per-doc
  pipeline.rs    // generic ingest loop Pipeline<D>; bounded queue, worker pool, retry/quarantine
  watcher.rs     // notify + debouncer → FileEvent; watch-only (no startup backfill)
  hash.rs        // sha256_of_bytes → hex ContentHash
  extract/{mod,pdf,docx,text}.rs   // Extractor trait + Registry dispatch by extension
  llm/{mod,lmstudio,mock}.rs       // LlmClient trait; LM Studio reqwest impl; mock behind feature
  store/{mod,mongo}.rs             // Store trait; MongoStore<D>: dedup, paths, quarantine, indexes
  model/mod.rs   // StoredDoc<C>, FileMeta, QuarantineRecord, extras_kv attribute-pattern helper
  domain/{mod,resume}.rs           // Domain trait + IndexSpec; ResumeDomain reference impl
```

| Module | Responsibility | Knows the domain? |
|---|---|---|
| `main` | Choose `D`, build deps, run | yes (picks one) |
| `config` | Load/validate settings | no |
| `pipeline` | Orchestrate stages, concurrency, retry/quarantine | generic over `D` |
| `watcher` | FS events → debounced paths | no |
| `hash` | SHA-256 of bytes | no |
| `extract/*` | bytes/path → `Extracted{ text, title }` | no |
| `llm/*` | text + json schema → raw JSON | no (schema injected) |
| `store/*` | persist / dedup / quarantine / indexes | generic over `D` |
| `model` | wire format of the stored doc | generic over core `C` |
| `domain/*` | the typed core + its JSON schema + its indexes | **this IS the domain** |

## Key types

```rust
struct StoredDoc<C> {
    #[serde(rename = "_id")] id: String, // hex sha256(bytes) = identity + free dedup
    core: C,                             // typed, domain-specific, indexable stable names
    extras: bson::Document,              // open variable tail (source of truth)
    extras_kv: Vec<Kv>,                  // attribute-pattern projection of extras (queryable)
    meta: FileMeta,
    schema_version: u32,
    ingested_at: bson::DateTime,
}
struct Kv { k: String, v: bson::Bson }
struct FileMeta {
    file_type: String,
    title: Option<String>,               // nullable — many documents carry none
    size: u64,
    modified: Option<bson::DateTime>,
    paths: Vec<String>,                  // same content seen under multiple names
}
struct QuarantineRecord {
    id: String, path: String, reason: String,
    raw_llm_output: Option<serde_json::Value>,
    errors: Vec<String>, quarantined_at: bson::DateTime,
}
```

Trait signatures:

- `Extractor { fn extensions(&self) -> &[&str]; fn extract(&self, bytes: &[u8], path: &Path) -> Result<Extracted, ExtractError>; }` — sync CPU work, run inside `spawn_blocking`.
- `LlmClient::structure(system, schema_name, schema, text) -> Result<serde_json::Value, LlmError>` — async (`async-trait`).
- `Store<D> { ensure_indexes; upsert_doc -> UpsertOutcome{Inserted|Existed}; add_path; quarantine }` — async.

## MongoDB indexing

**Universal (every domain):**

1. `_id` (= content hash) — implicit; dedup + idempotent upsert.
2. Compound `{ "meta.file_type": 1, "meta.title": 1 }` — the common query shape.
3. Multikey `{ "meta.paths": 1 }` — find a doc by any of its paths.

**Domain core indexes** from `D::index_spec()` on stable paths (e.g. `core.experience.company`),
with **partial/sparse** indexes for optional core fields, e.g. `core.email` with
`partialFilterExpression: { "core.email": { $exists: true, $type: "string" } }` so docs lacking
the field aren't indexed and the index stays small.

**Variable tail — attribute pattern (chosen).** Every write derives `extras_kv: [{k, v}, …]`
from `extras`, with one compound index `{ "extras_kv.k": 1, "extras_kv.v": 1 }`:

```js
// query: any doc with security clearance TS/SCI
db.coll.find({ extras_kv: { $elemMatch: { k: "security_clearance", v: "TS/SCI" } } })
```

Bounded, predictable index regardless of how many distinct keys appear; the raw `extras` object
is kept as the source of truth / for display. A per-domain `use_attribute_pattern` toggle leaves
room for a future domain to opt into a wildcard `extras.$**` index instead.

All index creation is idempotent (`create_indexes` is safe to re-run at startup).

## LM Studio integration

POST `{base_url}/v1/chat/completions`:

```jsonc
{
  "model": "<configured>",        // LM Studio maps/ignores
  "messages": [
    { "role": "system", "content": "<domain.system_prompt()>" },
    { "role": "user",   "content": "<extracted document text>" }
  ],
  "temperature": 0.0,             // deterministic extraction
  "stream": false,
  "response_format": {
    "type": "json_schema",
    "json_schema": {
      "name": "<domain.schema_name()>",
      "strict": true,
      "schema": { /* domain.json_schema() */ }
    }
  }
}
```

Take `choices[0].message.content` (a JSON string), parse to `Value`, then validate against
`D::Core` (we still validate even with `strict: true`, to catch runtime bugs/truncation).
Client uses a short connect timeout (~5s) to fail fast when LM Studio is down and a long request
timeout (~120s) since local models are slow. Errors map to `LlmError::{Unreachable, Status,
BadResponse}`; the pipeline's retry-once-then-quarantine policy sits above this. Oversized
`document_text` is truncated to a configured budget (chunking deferred).

## Concurrency & resilience

Watcher task → bounded `tokio::sync::mpsc` → consumer using `for_each_concurrent(N)` (N small,
1–4: the local LLM is a single-stream bottleneck; the queue mainly smooths bursts). CPU-bound
extraction runs in `spawn_blocking`; `pdf-extract` is wrapped in `catch_unwind` so a PDF panic
becomes a per-doc error. Graceful shutdown via `tokio::signal`.

## Dependencies (for the later build)

`tokio`, `notify` + `notify-debouncer-full`, `mongodb` 3 (use its re-exported `mongodb::bson` to
avoid a duplicate bson in the tree — verify with `cargo tree -d`), `serde`/`serde_json`,
`sha2` + `hex`, `pdf-extract`, `zip` (deflate only), `quick-xml`, `reqwest` (rustls-tls, no
OpenSSL), `thiserror` (+ `anyhow` only at the startup edge), `tracing` (+ `tracing-subscriber`),
`figment`, `futures`, `async-trait`. Dev: `tempfile`, `wiremock`, `tokio` test-util. A feature
`mock-llm` compiles a mock client so the full pipeline runs with no LM Studio.

## Build phases (later, separate work)

1. **Skeleton + extraction** (no Mongo, no LLM): config, error enum, watcher, hash, extractors +
   registry, tracing, a `--dry-run` printing `{path, hash, file_type, title, snippet}`.
   *Verify:* drop sample files, observe extraction; corrupt file logs without crashing; unit
   tests on extractors with committed fixtures.
2. **Storage + dedup** (Mongo via Docker, LLM = mock): model, MongoStore, `ensure_indexes`,
   hash-first dedup, paths append, quarantine, attribute-pattern `extras_kv`. *Verify* with
   `docker run -d -p 27017:27017 mongo:7`: copy under a new name → same `_id`, `paths` grows,
   indexes present via `getIndexes()`.
3. **Real LM Studio client + validate/retry/quarantine.** *Verify without LM Studio* using
   `wiremock`: valid JSON, malformed JSON (→ quarantine), timeout (→ retry then quarantine). A
   manual smoke test against real LM Studio is a checklist item, not a CI gate.
4. **Hardening + resume reference domain + index finalization:** graceful shutdown, concurrency
   tuning, a second toy domain stub to prove genericity compiles, README run instructions.

## Verification strategy

- **Extractors/watcher:** unit tests with `tempfile` + committed fixtures (non-empty text,
  expected title, corrupt file → `Err` not panic; debounce collapses rapid writes).
- **Mongo:** integration tests gated by `MONGO_TEST_URI` with a `mongo:7` service container —
  dedup, paths append, index presence, attribute-pattern `$elemMatch`, partial index. Random
  per-test collection for isolation.
- **LLM:** `wiremock` endpoint injected as `base_url`, plus `mock-llm` full-pipeline tests.
  **LM Studio is never in CI.**
- **Resilience:** feed a batch with corrupt files + garbage LLM output; assert good docs land,
  bad ones quarantine, the process never exits.
- **Determinism:** assert stored `_id` == precomputed SHA-256 of a fixture.

## Open risks carried forward

- `pdf-extract` can panic / pulls a heavy dep tree → `spawn_blocking` + `catch_unwind`; a
  fallback crate may be needed later. Scanned image-only PDFs yield no text — OCR is out of scope.
- Single domain per process; multi-domain routing (by directory/extension) is deferred.
- Large-document context handling: truncate in v1, chunk + merge later.
- Re-extraction when `schema_version` bumps is deferred.
- Stale-path cleanup on rename/delete is deferred (dedup is content-based, so a rename just
  appends a new path and the old one becomes stale).
- `bson` version must unify with `mongodb` 3's re-export (`cargo tree -d`).
