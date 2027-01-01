**EN** | [RU](spec.ru.md)

# 001 — dagster-clickhouse deployment

- Status: draft; the batch path was built before the approval
- Created: 2026-12-25
- Owner: repository owner
- Related: [architecture](../../docs/architecture.md), [deployment runbook](../../docs/runbooks/deploy.md); milestone M3 of the parent's `docs/ROADMAP.md`

## Why

The README of this repository promises: "Standalone Dagster deployment with Redpanda Kafka API, Spark/Iceberg, ClickHouse, and semantic model evaluation."
The batch path runs: CSV files into ClickHouse, the dbt package of the shared core, Dagster. The other parts of
that sentence do not exist. This spec defines what "deployed" means for the whole setup and collects what the
README leaves open.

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
- The raw tables follow the contract of the shared core, and the models come from its dbt package
  (submodule `core/`, parent ADR-0009).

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

- The shared core itself (data model, contracts, metric definitions): the repository [olist-lakehouse-core](https://github.com/dataengy/olist-lakehouse-core).
- Production concerns: high availability, backups, fine-grained access control.

## Open questions

- [NEEDS CLARIFICATION: The deployment target. Default: one machine with Compose, as today.]
- [NEEDS CLARIFICATION: Whether the raw tables move to Iceberg written by Spark (parent ADR-0003), or stay in ClickHouse. If they move, the Iceberg catalog and storage (parent question 7).]
- [NEEDS CLARIFICATION: Contracts of the served marts. FR-004 needs them; the core covers only the raw tables (parent question 17).]
- [NEEDS CLARIFICATION: Which tool evaluates the semantic model (parent question 9).]
- [NEEDS CLARIFICATION: BI: the README names no tool.]

## Done when

- [ ] From a clean clone, `make init`, `make doctor` and `make run` succeed.
- [ ] Every URL on the run page answers.
- [ ] The served datasets pass the shared data contracts.
- [ ] The teardown leaves nothing running and no data volume. Today `make stop` keeps the volume.
- [ ] The deployment runbook contains only commands that were run.

**EN** | [RU](spec.ru.md)
