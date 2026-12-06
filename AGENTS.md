# AquaGuard

- Requirements and grading for Topik 2 Varian B come from the [latest BRONE brief](docs/BRONE.txt), [course README section](README.md#proyek-akhir-pengolahan-dan-integrasi-data), [RUBRIK.md](RUBRIK.md), and the Varian B and shared acceptance sections of [TOPIK-2.md](TOPIK-2.md).
- Before starting or resuming a phase, read [docs/PROGRESS.md](docs/PROGRESS.md) for the review gate, outstanding acceptance checks, and observed results. Update it after each phase with the commands run, their results, and the next action. Update this file when operating conventions change.
- For Compose, simulator configuration, or checkpoint validation, follow the commands in [docs/W3.md](docs/W3.md).
- For historical backfill, Airflow, warehouse, or dashboard validation, follow [docs/W5.md](docs/W5.md).
- For simulator, ingestion, storage, signature, or metric changes, consult the relevant section of the [W1 proposal](docs/proposal-w1.md) and the [telemetry contract](src/contracts/telemetry-v1.schema.json). Keep UTC event time, stable sample IDs, separate delivery IDs, and explicit data coverage across live and batch paths.
- Run services locally through Docker Compose with pinned dependencies. Keep dashboard metrics traceable to pipeline output and match batch and streaming rules against the same fixtures. Preserve raw telemetry for audit and persist quality results independently of operational alerts.
- Record verified evidence and AI assistance as work proceeds. Attribute individual work only to actual contributions. Get user approval before a commit, push, destructive operation, or advance past the current phase review gate.

## Agent skills

- Issues and specs live in `.scratch/`. When working inside the enclosing coursework repository, consult its `docs/agents/` conventions for issue tracking, triage, and single-context domain docs.
