**EN** | [RU](deploy.ru.md)

# Runbook: deploying dagster-clickhouse

The deployment is local: ClickHouse in Docker Compose and Dagster as a process on the same machine.
Picture: [architecture](../architecture.md). Requirements: [spec 001](../../specs/001-dagster-clickhouse-deployment/spec.md).

## What was checked

| Step | Evidence |
|---|---|
| Dependencies, `dbt deps`, `dbt parse`, tests | Run on 2026-12-25 for this page in a clean copy: 2 tests pass |
| `make materialize` on the full dataset | Reported by the author of the code on 2026-12-25: 38 of 38 dbt nodes pass. *Not repeated* for this page |
| Removal with the data volume | *Not verified* |

## Prerequisites

- Docker with Compose, `git`, `make`, `just`, `uv`.
- The nine CSV files of the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) in a folder outside the repository.
- Free ports for ClickHouse (`CLICKHOUSE_HTTP_PORT`) and Dagster (`DAGSTER_PORT`).

## Configuration

`make init` creates `.env` from `.env.template`, gets the submodule `core/` and installs the dependencies.
Every key is required; there are no defaults in the code. Two keys are empty in the template:

| Key | What to write |
|---|---|
| `OLIST_DATA_DIR` | The folder with the CSV files; a path with a space goes into double quotes |
| `CLICKHOUSE_PASSWORD` | Any non-empty local password |

`.env` is ignored by git. `make doctor` checks the tools, the submodule, these two keys and the header of
every CSV file against the contract of the core.

## Start

```bash
make run
```

It starts ClickHouse, writes and opens `scripts/run/index.html` with the links, and keeps the Dagster UI in
the foreground. In the UI choose *Materialize all*. The same without the UI:

```bash
make materialize
```

A run replaces every raw table completely, so it can be repeated.

## Verify

In the UI every raw asset shows the number of loaded rows in its metadata. The counts reported with the full run above:

| Table | Rows |
|---|---|
| `orders` | 99,441 |
| `order_items` | 112,650 |
| `order_payments` | 103,886 |
| `order_reviews` | 99,224 |
| `customers` | 99,441 |
| `products` | 32,951 |
| `sellers` | 3,095 |
| `geolocation` | 1,000,163 |
| `product_category_name_translation` | 71 |

`make materialize` keeps no history that the UI could show: there is no `DAGSTER_HOME`. After it, count in ClickHouse
(*not run* for this page; `olist_raw` is the value of `OLIST_RAW_SCHEMA`):

```bash
docker compose exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
  --param_db olist_raw --query "select name, total_rows from system.tables where database = {db:String} order by name"'
```

The dbt assets run the tests of the core on the key of every model.

## Stop and remove

`Ctrl+C` stops Dagster. `make stop` stops ClickHouse and keeps its data in the volume `clickhouse-data`.
To delete the data too (*not verified*; there is no `make` target for it yet):

```bash
docker compose down --volumes
```

The CSV files are outside the repository and are not touched.

## Cost drivers

None beyond the machine: nothing runs in a cloud.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `make doctor` prints `[MISS]` for a key | The key is empty in `.env`; fill it |
| `make doctor` prints `[MISS]` for the submodule | The clone was made without `--recurse-submodules`; run `make init` |
| `header … does not match contract …` | A CSV file differs from the contract: another version of the dataset, or a file saved again by a spreadsheet. Take the published file |
| Compose stops on a missing variable | A key of `docker-compose.yml` is empty in `.env`; the message names it |
| A port is in use | Another service has it; change `CLICKHOUSE_HTTP_PORT` or `DAGSTER_PORT` in `.env` |

**EN** | [RU](deploy.ru.md)
