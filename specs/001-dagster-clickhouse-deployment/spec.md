**EN** | [RU](spec.ru.md)

# 001 — dagster-clickhouse deployment

- Status: draft
- Created: 2026-12-25
- Owner: repository owner
- Related: [architecture](../../docs/architecture.md), [deployment runbook](../../docs/runbooks/deploy.md); milestone M3 of the parent's `docs/ROADMAP.md`

## Why

The README of this repository promises: "Standalone Dagster deployment with Redpanda Kafka API, Spark/Iceberg, ClickHouse, and semantic model evaluation."
Nothing is deployable yet. This spec defines what "deployed" means for this setup before any
technology detail is fixed, and collects what the README leaves open.

## Users and scenarios

### S1 — Deploy from a clean clone (P1)

As an engineer who cloned only this repository, I want one command that deploys the setup and
shows where everything is, so that I do not need the parent project.

Acceptance:
- Given a filled `.env`, when I run `make run`, then the setup is deployed and
  `scripts/run/index.html` opens with the service URLs.

### S2 — Same data, same answers (P1)

As an analyst, I want the datasets and metrics of this setup to match the local core, so that
setups can be compared.

Acceptance:
- Given the same source data, when the pipeline has run, then the served datasets pass the
  same data contracts as in the local core.
- [NEEDS CLARIFICATION: how this setup receives the shared core; parent question 1]

### S3 — Tear down (P1)

As the owner, I want one command that removes the deployment.

## Requirements

- **FR-001** The setup deploys the stack named in its README.
- **FR-002** It runs when cloned alone: `make run` is the entry point and generates
  `scripts/run/index.html`.
- **FR-003** Settings come from `.env` without defaults; secrets never enter the repository.
- **FR-004** The served datasets are validated against the shared data contracts.
- **FR-005** One command tears the deployment down.
- **FR-006** Loads and builds are Dagster assets or jobs; the orchestrator holds no business logic (parent ADR-0004).

## Out of scope

- The stack-independent core itself (data model, contracts, metric definitions): the parent project.
- Production concerns: high availability, backups, fine-grained access control.

## Open questions

- [NEEDS CLARIFICATION: How this setup receives the stack-independent core when cloned alone (parent question 1).]
- [NEEDS CLARIFICATION: The deployment target: one machine with Compose, or a cluster.]
- [NEEDS CLARIFICATION: Which tool evaluates the semantic model (parent question 9).]
- [NEEDS CLARIFICATION: Transformations and BI: the README names neither; dbt is expected to come with the shared core.]
- [NEEDS CLARIFICATION: Iceberg catalog and storage (parent question 7).]

## Done when

- [ ] From a clean clone, `make init`, `make doctor` and `make run` succeed.
- [ ] Every URL on the run page answers.
- [ ] The served datasets pass the shared data contracts.
- [ ] The teardown leaves nothing running.
- [ ] The deployment runbook contains only commands that were run.

**EN** | [RU](spec.ru.md)
