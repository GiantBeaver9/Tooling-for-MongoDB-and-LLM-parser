# Tooling for MongoDB and LLM parser

A long-running Rust daemon that watches a directory, ingests documents as they arrive,
extracts structured data with a **local LLM (LM Studio)**, and stores polymorphic records in
**MongoDB** — typed where it matters (the core fields), open where it has to be (the variable
tail).

> **Status:** design phase. The repository currently contains the architecture only — no
> application code yet. The design is intentionally captured for review *before* any code is
> written, because unravelling poor architecture later is costlier than agreeing on it now.

## Read this first

**[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — the full design: end-to-end data flow, the
pluggable domain seam, module layout, MongoDB indexing (attribute pattern), LM Studio
integration, the four build phases, and the verification strategy.

## At a glance

- **Pipeline:** `watch → hash → dedup → extract → LLM structure → validate → store`, hash-first
  so duplicates skip the expensive stages, with a retry-once-then-quarantine path for bad LLM
  output. A bad file fails its own document, never the daemon.
- **Identity:** `_id` is the SHA-256 of the file bytes — stable, unique per content, free dedup.
- **Domain-agnostic:** the typed core schema is a pluggable `Domain` trait (resume is just a
  reference implementation); changing the use case is a one-line change.
- **Storage:** typed `core` + open `extras` tail + file metadata, with an attribute-pattern
  index (`extras_kv`) so the variable tail is queryable.

## Scope

Structured-field extraction and storage. Retrieval, embeddings, and semantic search are out of
scope for now (the record shape leaves room for a vector field later).
