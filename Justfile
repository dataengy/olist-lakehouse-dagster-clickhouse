# Внутренние и технические операции olist-lakehouse-dagster-clickhouse.
# Пользовательские команды — в Makefile (`make help`); он вызывает рецепты отсюда.
# Настройки — только из .env (см. .env.template); нет ключа или файла — ошибка.

set shell := ["bash", "-euo", "pipefail", "-c"]
set dotenv-load
set dotenv-required
set positional-arguments

dagster_host := env("DAGSTER_HOST")
dagster_port := env("DAGSTER_PORT")

default:
    @just --list --unsorted

# Подмодуль core, зависимости, dbt-пакет ядра
init:
    git submodule update --init
    uv sync
    just dbt-prepare

# Взять Postgres и ClickHouse из shared-infra этой машины: выдать проекту базы и записать их в .env
env-shared:
    #!/usr/bin/env bash
    set -euo pipefail
    for k in SHARED_INFRA_DIR SHARED_PROJECT SHARED_REDIS_DB; do
        [ -n "$(printenv "$k")" ] || { echo "$k пуст — заполните в .env (шаблон: .env.template)" >&2; exit 1; }
    done
    shared="${SHARED_INFRA_DIR/#\~/$HOME}"
    # чистое окружение: значения нашего .env не должны перекрыть настройки самой shared-infra
    shared_just() { env -i HOME="$HOME" PATH="$PATH" just -f "$shared/Justfile" "$@"; }
    shared_just up
    shared_just provision "$SHARED_PROJECT" "$SHARED_REDIS_DB"  # повторный запуск сохраняет пароли
    uv run python scripts/env-shared.py .env "$shared" "$SHARED_PROJECT"

# Проверка окружения: что есть, чего не хватает
doctor:
    #!/usr/bin/env bash
    set -uo pipefail
    bad=0
    ok() { echo "  [ok]   $1"; }
    note() { echo "  [--]   $1"; }
    miss() { echo "  [MISS] $1"; bad=1; }
    check() { local out; if out=$(uv run python -c "$2" 2>&1); then ok "$1"; else miss "$1: $(tail -n 1 <<<"$out")"; fi; }

    for c in bash git uv docker curl; do command -v "$c" >/dev/null && ok "$c" || miss "$c"; done
    [ -f core/dbt/dbt_project.yml ] && ok "подмодуль core" || miss "подмодуль core — make init"
    empty=0
    for k in $(sed -nE 's/^([A-Z_]+)=.*/\1/p' .env.template | grep -v '^SHARED_'); do
        # пароль выключенной части не нужен
        [[ $k != POSTGRES_PASSWORD || ",$COMPOSE_PROFILES," == *,cdc,* ]] || continue
        [[ $k != METABASE_ADMIN_PASSWORD || ",$COMPOSE_PROFILES," == *,bi,* ]] || continue
        [ -n "$(printenv "$k")" ] || { miss "$k — заполните в .env (шаблон: .env.template)"; empty=1; }
    done
    [ $empty = 0 ] && ok "ключи .env"

    if ! ls "$(printenv OLIST_DATA_DIR)"/*.csv >/dev/null 2>&1; then
        note "в OLIST_DATA_DIR нет CSV — их скачает первый запуск"
    else
        # недостающие файлы первый запуск скачает, поэтому проверяются только имеющиеся
        check "CSV в OLIST_DATA_DIR соответствуют контракту" 'import os, pathlib; from olist_core import csv_path, load_contract; d = os.environ["OLIST_DATA_DIR"]; [csv_path(d, t) for t in load_contract("core/contracts/olist.odcs.yaml") if (pathlib.Path(d) / t.file).exists()]'
    fi

    if ! docker info >/dev/null 2>&1; then
        miss "Docker не отвечает"
    elif ! services=$(docker compose config --services); then
        miss "docker compose: ошибка в настройках (см. выше)"
    else
        stopped=" "
        for s in $services; do
            health=$(docker compose ps --format '{{{{.Health}}' "$s")
            case "$health" in
                healthy) ok "контейнер $s" ;;
                "") note "контейнер $s не запущен — его поднимет make run"; stopped="$stopped$s " ;;
                *) miss "контейнер $s: $health" ;;
            esac
        done
        # незапущенный контейнер уже отмечен выше; базы вне compose (shared-infra) проверяются всегда
        [[ $stopped == *" postgres "* || ",$COMPOSE_PROFILES," != *,cdc,* ]] || check "Postgres отвечает" 'from olist_dagster import pg; pg.connect().close()'
        [[ $stopped == *" clickhouse "* ]] || check "ClickHouse отвечает" 'from olist_dagster import ch; ch.client().command("select 1")'
        if [[ $stopped != *" connect "* && ",$COMPOSE_PROFILES," == *,cdc,* ]]; then
            curl -fsS -o /dev/null "http://$CONNECT_HOST:$CONNECT_PORT/connectors" && ok "Kafka Connect отвечает" || miss "Kafka Connect"
        fi
    fi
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

# Контейнеры из COMPOSE_PROFILES в фоне
up:
    #!/usr/bin/env bash
    set -euo pipefail
    [ -n "$COMPOSE_PROFILES" ] || exit 0  # базы общие, остальное выключено: своих контейнеров нет
    # общие базы — в сети до запуска: сохранённый коннектор стартует сразу и без Postgres остался бы в FAILED
    docker compose up --no-start
    just _shared connect
    docker compose up -d --wait

# Базы shared-infra входят в сеть проекта, а не наоборот: в общей сети Kafka Connect, Redpanda и Metabase,
# которые не спрашивают пароль, были бы открыты всем её контейнерам. Сами базы при этом не перезапускаются.
_shared action:
    #!/usr/bin/env bash
    set -euo pipefail
    read -r project network < <(docker compose config --format json | uv run python -c 'import json, sys; c = json.load(sys.stdin); print(c["name"], c["networks"]["default"]["name"])')
    if [[ $1 == disconnect ]]; then
        # всё чужое в сети, а не базы из .env: профили и имена баз с тех пор могли смениться
        docker ps --all --filter "network=$network" --format '{{{{ .Names }} {{{{ .Label "com.docker.compose.project" }}' | while read -r c owner; do
            [[ $owner == "$project" ]] || docker network disconnect "$network" "$c"
        done
        exit
    fi
    databases=()
    [[ ",$COMPOSE_PROFILES," == *,ch,* ]] || databases+=("$CLICKHOUSE_INTERNAL_HOST")
    [[ ",$COMPOSE_PROFILES," == *,pg,* || ",$COMPOSE_PROFILES," != *,cdc,* ]] || databases+=("$POSTGRES_INTERNAL_HOST")
    for c in ${databases[@]+"${databases[@]}"}; do
        joined=$(docker inspect --type container "$c" --format "{{{{ if index .NetworkSettings.Networks \"$network\" }}yes{{{{ end }}")
        [ -n "$joined" ] || docker network connect "$network" "$c"
    done

# Контейнеры в фоне, страница со ссылками, Dagster UI на переднем плане
run: dbt-prepare index up
    uv run python -m webbrowser "file://$PWD/scripts/run/index.html"
    uv run dg dev --host {{ dagster_host }} --port {{ dagster_port }}

# Весь конвейер без UI в режиме из COMPOSE_PROFILES; с профилем bi в конце открывает дашборд в браузере
materialize: dbt-prepare up
    uv run python -m olist_dagster.definitions

# Упрощённый режим, каким бы ни был .env: CSV прямо в ClickHouse, без Postgres и CDC; дашборд, сверка
simple:
    COMPOSE_PROFILES="$(tr , '\n' <<<"$COMPOSE_PROFILES" | { grep -vxE 'pg|cdc' || true; } | paste -sd, -)" just materialize verify

# Обновить дашборд Metabase и открыть его в браузере
bi: up
    uv run python -m olist_dagster.bi

# Сверка этапов: CSV = Postgres = сырые таблицы = CDC
verify: up
    uv run python -m olist_dagster.verify

# Вставка, изменение и удаление заказа в Postgres и их след в ClickHouse
cdc-demo: up
    uv run python -m olist_dagster.cdc_demo

# Удалить всё, что создал CDC, и том Redpanda; тома Postgres и ClickHouse остаются
[confirm("Удалить коннектор, слот репликации, CDC-таблицы ClickHouse и том Redpanda? [y/N]")]
cdc-reset:
    #!/usr/bin/env bash
    set -euo pipefail
    [[ ",$COMPOSE_PROFILES," == *,cdc,* ]] || { echo "Верните в COMPOSE_PROFILES части, с которыми работал поток: cdc, а для своей базы и pg" >&2; exit 1; }
    # имя тома — до удаления: `down -v` здесь нельзя, он стёр бы и тома баз
    volume=$(docker compose --profile cdc config --format json | uv run python -c 'import json, sys; print(json.load(sys.stdin)["volumes"]["redpanda-data"]["name"])')
    # поднять только базы: неисправный Metabase сбросу не мешает
    databases=$(docker compose config --services | grep -xE 'postgres|clickhouse' || true)
    [ -z "$databases" ] || docker compose up -d --wait $databases
    uv run python -m olist_dagster.cdc check  # есть чужое — поток не трогаем
    # остановить до сброса: зависший Kafka Connect держит слот, а работающий создал бы его снова
    docker compose --profile cdc rm --stop --force connect redpanda
    uv run python -m olist_dagster.cdc reset
    docker volume rm --force "$volume"

# Остановить контейнеры проекта (тома остаются, shared-infra не затрагивается)
stop:
    just _shared disconnect
    docker compose --profile '*' down  # все профили: и те, что были включены до env-shared
    @if [[ ",$COMPOSE_PROFILES," == *,cdc,* ]]; then echo "Слот репликации остался в Postgres и копит журнал, пока поток стоит. Поток больше не нужен — just cdc-reset"; fi
