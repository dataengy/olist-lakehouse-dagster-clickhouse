# Пользовательские операции olist-lakehouse-dagster-clickhouse. Логику и длинные команды держит Justfile.
# Настройки — в .env (создаётся из .env.template автоматически). Справка: make help

.DEFAULT_GOAL := help
JUST ?= just
RUN   := $(JUST)

.PHONY: help init env-shared doctor test run materialize verify cdc-demo cdc-reset stop

help: ## Список команд
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-20s %s\n", $$1, $$2}'

.env:
	cp .env.template .env
	@echo "Создан .env из шаблона — проверьте значения."

init: .env ## Создать .env, подтянуть подмодуль core и зависимости
	@$(RUN) init

env-shared: .env ## Взять Postgres и ClickHouse из shared-infra этой машины вместо своих
	@$(RUN) env-shared

doctor: .env ## Проверить окружение
	@$(RUN) doctor

test: .env ## Тесты
	@$(RUN) test

run: .env ## Поднять контейнеры и Dagster UI, открыть страницу со ссылками
	@$(RUN) run

materialize: .env ## Прогнать весь конвейер без UI: от CSV до моделей dbt и CDC
	@$(RUN) materialize

verify: .env ## Сверить CSV, Postgres, сырые таблицы и CDC
	@$(RUN) verify

cdc-demo: .env ## Показать вставку, изменение и удаление заказа через CDC
	@$(RUN) cdc-demo

cdc-reset: .env ## Удалить всё, что создал CDC (с подтверждением; базы остаются)
	@$(RUN) cdc-reset

stop: .env ## Остановить контейнеры проекта (данные остаются в томах)
	@$(RUN) stop
