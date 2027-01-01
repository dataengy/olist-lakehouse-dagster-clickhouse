[EN](/.ai/AGENTS.md) | **RU**

# AGENTS.md — Olist Lakehouse: dagster-clickhouse

Контракт для каждого агента, который пишет код в этом репозитории: сетап с Dagster и ClickHouse на одной машине.
Это часть [Olist Lakehouse](https://github.com/dataengy/olist-lakehouse), которая работает и при отдельном клонировании.
Полные правила — в родителе: [`AGENTS.ru.md`](https://github.com/dataengy/olist-lakehouse/blob/main/.ai/AGENTS.ru.md) и [конституция](https://github.com/dataengy/olist-lakehouse/blob/main/specs/constitution.ru.md).

## Сначала прочитайте

- [`README.ru.md`](/README.ru.md): что здесь есть, в каком состоянии и как запускать.
- [`specs/001-dagster-clickhouse-deployment/spec.ru.md`](/specs/001-dagster-clickhouse-deployment/spec.ru.md): что нужно построить; в заголовке сказано, утвердил ли это владелец.
- [`docs/architecture.ru.md`](/docs/architecture.ru.md): из каких частей всё состоит и как они связаны.

## Только здесь

- Базы могут быть общими с другими проектами этой машины. Удаляйте только созданное этим проектом.
- Здесь изменение ядра проверяется в ClickHouse. Переносите пин `core/` только на слитый коммит и с полным запуском.

## Правила

1. **Сначала спецификация.** Никакого кода, Compose-файлов и инфраструктуры без спецификации, которую утвердил владелец. Неизвестное — это `[NEEDS CLARIFICATION: …]` в спецификации, а не догадка.
2. **Два языка.** У `README.md`, `docs/**`, каждого `spec.md` и этого файла есть русский двойник, который меняется тем же коммитом. Проверка — скриптом родителя: `python3 <родитель>/scripts/docs_check.py <этот клон>`.
3. **Ядро.** `core/` — место сабмодуля [olist-lakehouse-core](https://github.com/dataengy/olist-lakehouse-core). Меняйте его в его репозитории; здесь переносится только пин.
4. **Настройки** берутся только из `.env`, без значений по умолчанию в коде. Секреты и данные не попадают в git.
5. **Доказательство.** `make test` проходит перед каждым коммитом; список команд — `make help`. То, что не запускалось, помечается *не проверено*.
6. **Git.** Ветки под задачу, Conventional Commits с номером спецификации (`feat(001): …`). Коммит после каждой законченной задачи и сразу push. Сливает, ставит теги и переносит пины владелец.

## Порядок работы

Spec-Driven Development решает, что строить, [Superpowers](https://github.com/obra/superpowers) — как строить и
доказывать, [Ponytail](https://github.com/DietrichGebert/ponytail) — сколько. В Claude Code `.claude/settings.json` предлагает оба
плагина и `olist` — плагин родителя: начинайте с его скилла `olist:sdd`.

[EN](/.ai/AGENTS.md) | **RU**
