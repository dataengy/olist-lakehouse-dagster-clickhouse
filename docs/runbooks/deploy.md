**EN** | [RU](deploy.ru.md)

# Runbook: deploying dagster-clickhouse

*Not verified: nothing is deployable yet.* This page fixes the shape of the procedure and what
must be known before the first deployment. A command appears here only after it was run.
Target picture: [architecture](../architecture.md). Requirements: [spec 001](../../specs/001-dagster-clickhouse-deployment/spec.md).

## Before the first deployment

- [ ] The specification is approved and its plan is written.
- [ ] The cost drivers below are reviewed.
- [ ] The teardown command exists and was tried on an empty deployment.

## Prerequisites (expected)

- A container runtime with Compose, if the target is one machine (open).
- `make` and `just`.

## Configuration (planned)

`make init` creates `.env` from `.env.template`. Every key is required; there are no defaults.
Secrets stay outside the repository.

## Deploy (planned)

`make doctor` checks the prerequisites, `make run` deploys. The run generates and opens
`scripts/run/index.html` with the service URLs.

## Verify (planned)

Every URL on the run page answers; the served datasets pass the shared data contracts.

## Tear down (planned)

One command removes everything the deployment created.

## Cost drivers

- None beyond the machine if the target is local. If the target is a cluster or a cloud host, the cost drivers are listed here before the first deployment.

## Troubleshooting

Empty until the first deployment.

**EN** | [RU](deploy.ru.md)
