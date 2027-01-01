**EN** | [RU](spec.ru.md)

# 002 — Ingest: source database, batch load and change data capture

- Status: draft
- Created: 2026-12-25
- Owner: repository owner
- Related: [architecture](../../docs/architecture.md#next-ingest-from-a-source-database), [spec 001](../001-dagster-clickhouse-deployment/spec.md);
  questions 2, 3 and 5 of the parent's `docs/OPEN-QUESTIONS.md`

## Why

Today the setup loads CSV files straight into ClickHouse. A real warehouse is filled from an operational
database, by a scheduled batch and by a stream of changes. This spec adds that part of the path: the
dataset goes into a source database first, and ClickHouse gets it from there in both ways. The models of
the shared core must not notice the difference.

No code of this spec is on `main`. Code exists on the branch of pull request 5; it was started before this spec was
approved. It also has a simple mode and a dashboard that this spec does not cover, see the open questions.

## Users and scenarios

### S1 — Get the data with one command (P1)

As an engineer who has only the repository, I want the dataset to be downloaded and loaded, so that I do not
look for files by hand.

Acceptance:
- Given a filled `.env` and an empty data folder, when I run the pipeline, then the nine files are in `OLIST_DATA_DIR` and their rows
  are in the source database.
- Given files that are already there, when I run it again, then nothing is downloaded, no row of a table with a key
  changes, and `geolocation`, which has no key, is reloaded with the same rows.

### S2 — Batch load from the source (P1)

As an analyst, I want the marts to give the same answers as before, so that the new source changes nothing for me.

Acceptance:
- Given the loaded source database, when the batch has run, then the raw tables in ClickHouse have the same names,
  columns and values as with the direct load, and all tests of the core pass.

### S3 — See a change arrive (P2)

As an engineer, I want an insert, an update and a delete in the source to appear in ClickHouse without a new
batch, so that I can show how change data capture works.

Acceptance:
- Given a running stream, when a demonstration order is inserted, updated and deleted in the source, then each
  step is visible in ClickHouse within the time limit set in `config/config.yaml`, and the counts at the end equal those at
  the start.

### S4 — Prove that nothing was lost (P1)

As an engineer, I want one command that compares every stage, so that I do not trust the pipeline blindly.

Acceptance:
- Given a finished run, when I run the check, then it compares the files, the source, the raw tables and the state
  from the stream, names every table that differs and fails if there is one.
- The stream is not compared for `geolocation`, which it does not carry.
- Given a setup that runs the batch path only, then the check compares the stages that exist.

### S5 — Recover without guessing (P2)

As an engineer, I want the stream to recover or to say what to do, so that a stopped container does not end in silent gaps.

Acceptance:
- Given a stream that was stopped and whose log is still kept, when it starts again, then it continues without a gap.
- Given a lost log, a lost slot or missing stream tables in ClickHouse, when it starts again, then a new snapshot is
  taken, or the run stops and names the command that repairs it.

## Requirements

- **FR-001** The dataset is downloaded into `OLIST_DATA_DIR`, outside git. A folder filled by hand works as well.
- **FR-002** The tables of the source database are built from the contract of the shared core, with its keys and
  required columns. The contract stays the only description of the schema.
- **FR-003** Loading the same files again changes no row of a table with a key. A table without a key (`geolocation`)
  is replaced completely and holds the same rows afterwards.
- **FR-004** The interface of the raw layer does not change: names, columns, optional columns, and text exactly as in
  the file, including values that hold only spaces.
- **FR-005** The stream carries inserts, updates and deletes. A table without a key (`geolocation`) is loaded by batch only.
- **FR-006** One command compares, over all stages, the row counts, missing values in every optional column, blank values in
  optional text columns, and a checksum of the content: counts alone do not show a lost update.
- **FR-007** By default the setup starts its own databases. Switching to services that already run on the machine is
  a change in `.env`, not in the code. Names that are shared by a whole server, such as the replication slot, are set there too.
- **FR-008** Passwords are only in `.env`. They do not appear in SQL text, connector settings,
  error messages, logs or the run page. Published ports are open on the local machine only.
- **FR-009** Every component runs without a paid licence.
- **FR-010** One command removes everything the stream created in both databases. A replication slot left behind makes the
  source keep its log and fill the disk. The size of the kept log is limited by a setting; where the setup cannot set the
  limit, because the server is not its own, it says so.
- **FR-011** Times are stored in UTC in every stage.

## Out of scope

- Spark and Iceberg: [spec 001](../001-dagster-clickhouse-deployment/spec.md).
- Changes in the shared core; problems with the contract are reported there.
- Other targets than ClickHouse.

## Open questions

- [NEEDS CLARIFICATION: The transport of changes. Default: a broker with the Kafka API, because the README names Redpanda, and a connector that reads the Postgres log. Alternative: a loader without a broker.]
- [NEEDS CLARIFICATION: What the stream carries. The parent's default is a replay of order events (question 5); this spec proposes the change log of the source database. Default for this setup: the change log.]
- [NEEDS CLARIFICATION: The memory budget. The stream adds a broker, a connector and a second database (parent question 3). Default: the parent's 8 GB for one profile on a 16 GB machine.]
- [NEEDS CLARIFICATION: What the licence of the dataset, CC BY-NC-SA 4.0 according to Kaggle, allows for an automatic download (parent question 2). Default: the download is for local, non-commercial use, and no file enters a repository.]
- [NEEDS CLARIFICATION: Whether the simple mode of the branch, CSV straight to ClickHouse without the source database and the stream, belongs to this spec. Default: yes, as the batch path of spec 001 that stays available.]
- [NEEDS CLARIFICATION: Whether the Metabase dashboard of the branch belongs here or to a spec of its own. Default: its own spec; here it is an optional part that can be left out.]
- [NEEDS CLARIFICATION: Whether rows of the source that are not in the files are an error of the check. Default: yes, outside the demonstration.]

## Done when

- [ ] From a clean clone with an empty data folder, one command fills the source database, the raw tables and the marts.
- [ ] The raw tables hold the same values as with the direct load (checksum of every table).
- [ ] A second full run changes no row of a table with a key.
- [ ] The comparison of the stages passes.
- [ ] The demonstration shows an insert, an update and a delete, and leaves the counts unchanged.
- [ ] The same steps pass once with the setup's own databases and once with services that already run.
- [ ] After the removal neither database holds an object of the stream.
- [ ] The runbook states the measured memory use.

**EN** | [RU](spec.ru.md)
