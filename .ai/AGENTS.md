**EN** | [RU](/.ai/AGENTS.ru.md)

# AGENTS.md — Olist Lakehouse: dagster-clickhouse

The contract for every coding agent in this repository: a setup with Dagster and ClickHouse on one machine.
It is a part of [Olist Lakehouse](https://github.com/dataengy/olist-lakehouse) and works when cloned alone. The full rules
are in the parent: [`AGENTS.md`](https://github.com/dataengy/olist-lakehouse/blob/main/.ai/AGENTS.md) and the [constitution](https://github.com/dataengy/olist-lakehouse/blob/main/specs/constitution.md).

## Read first

- [`README.md`](/README.md): what is here, its status and how to run it.
- [`specs/001-dagster-clickhouse-deployment/spec.md`](/specs/001-dagster-clickhouse-deployment/spec.md): what is to be built; its header says whether the owner approved it.
- [`docs/architecture.md`](/docs/architecture.md): the parts and how they connect.

## Only here

- The databases may be shared with other projects of this machine. Drop only what this project created.
- This is where a change of the core is proven on ClickHouse. Move the pin of `core/` only to a merged commit and with a full run.

## Rules

1. **Spec first.** No code, Compose file or infrastructure without a spec the owner approved. Unknowns are `[NEEDS CLARIFICATION: …]` in the spec, not guesses.
2. **Two languages.** `README.md`, `docs/**`, every `spec.md` and this file have a Russian twin, changed in the same commit. Check with the script of the parent: `python3 <parent>/scripts/docs_check.py <this clone>`.
3. **Core.** `core/` is the place of the submodule [olist-lakehouse-core](https://github.com/dataengy/olist-lakehouse-core). Change it in its own repository; here only the pin moves.
4. **Settings** come from `.env` only, without defaults in code. Secrets and data never enter git.
5. **Proof.** `make test` passes before every commit; `make help` lists the commands. What was not run is marked *not verified*.
6. **Git.** Feature branches, Conventional Commits with the spec number (`feat(001): …`). Commit after every finished task and push straight away. The owner merges, tags and moves pins.

## Way of working

Spec-Driven Development decides what is built, [Superpowers](https://github.com/obra/superpowers) how it is built and
proven, [Ponytail](https://github.com/DietrichGebert/ponytail) how much. In Claude Code `.claude/settings.json` offers both
plugins and `olist`, the plugin of the parent: start with its skill `olist:sdd`.

**EN** | [RU](/.ai/AGENTS.ru.md)
