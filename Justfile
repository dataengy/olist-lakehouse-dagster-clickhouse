# Внутренние и технические операции olist-lakehouse-dagster-clickhouse.
# Пользовательские команды — в Makefile (`make help`); он вызывает рецепты отсюда.
# Настройки — только из .env (см. .env.template); нет ключа или файла — ошибка.

set shell := ["bash", "-euo", "pipefail", "-c"]
set dotenv-load
set dotenv-required
set positional-arguments

dagster_module := "olist_dagster.definitions"
dagster_host := env("DAGSTER_HOST")
dagster_port := env("DAGSTER_PORT")

default:
    @just --list --unsorted

# Подмодуль core, зависимости, dbt-пакет ядра
init:
    git submodule update --init
    uv sync
    just dbt-prepare

# Проверка окружения: что есть, чего не хватает
doctor:
    #!/usr/bin/env bash
    set -uo pipefail
    bad=0
    for c in bash git uv docker; do command -v "$c" >/dev/null && echo "  [ok]   $c" || { echo "  [MISS] $c"; bad=1; }; done
    [ -f core/dbt/dbt_project.yml ] && echo "  [ok]   подмодуль core" || { echo "  [MISS] подмодуль core — make init"; bad=1; }
    for k in OLIST_DATA_DIR CLICKHOUSE_PASSWORD; do
        [ -n "$(printenv "$k")" ] && echo "  [ok]   $k" || { echo "  [MISS] $k — заполните в .env (шаблон: .env.template)"; bad=1; }
    done
    uv run python -c 'import os; from olist_core import csv_path, load_contract; [csv_path(os.environ["OLIST_DATA_DIR"], t) for t in load_contract("core/contracts/olist.odcs.yaml")]' \
        && echo "  [ok]   CSV в OLIST_DATA_DIR соответствуют контракту" || { echo "  [MISS] CSV в OLIST_DATA_DIR не соответствуют контракту (см. ошибку выше)"; bad=1; }
    exit $bad

# dbt: пакет ядра и manifest (нужны Dagster и тестам)
dbt-prepare:
    uv run dbt deps --project-dir dbt
    uv run dbt parse --project-dir dbt --profiles-dir dbt

# Тесты
test: dbt-prepare
    uv run pytest

# Страница со ссылками на сервисы: scripts/run/index.html из шаблона и .env
index:
    uv run python -c 'import os, string, sys; print(string.Template(open(sys.argv[1], encoding="utf-8").read()).substitute(os.environ))' scripts/run/index.template.html > scripts/run/index.html

# ClickHouse в фоне, страница со ссылками, Dagster UI на переднем плане
run: dbt-prepare index
    docker compose up -d --wait
    uv run python -m webbrowser "file://$PWD/scripts/run/index.html"
    uv run dagster dev -m {{ dagster_module }} -h {{ dagster_host }} -p {{ dagster_port }}

# Весь конвейер без UI: сырые таблицы, затем модели dbt
materialize: dbt-prepare
    docker compose up -d --wait
    uv run dagster asset materialize -m {{ dagster_module }} --select '*'

# Остановить ClickHouse (том с данными остаётся)
stop:
    docker compose down
