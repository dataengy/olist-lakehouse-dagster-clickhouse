# Пользовательские операции olist-lakehouse-dagster-clickhouse. Логику и длинные команды держит Justfile.
# Настройки — в .env (создаётся из .env.template автоматически). Справка: make help

.DEFAULT_GOAL := help
JUST ?= just
RUN   := $(JUST)

.PHONY: help init doctor test run materialize stop

help: ## Список команд
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-20s %s\n", $$1, $$2}'

.env:
	cp .env.template .env
	@echo "Создан .env из шаблона — проверьте значения."

init: .env ## Создать .env, подтянуть подмодуль core и зависимости
	@$(RUN) init

doctor: .env ## Проверить окружение
	@$(RUN) doctor

test: .env ## Тесты
	@$(RUN) test

run: .env ## Поднять ClickHouse и Dagster UI, открыть страницу со ссылками
	@$(RUN) run

materialize: .env ## Прогнать весь конвейер без UI: сырые таблицы и модели dbt
	@$(RUN) materialize

stop: .env ## Остановить ClickHouse (данные остаются в томе)
	@$(RUN) stop
