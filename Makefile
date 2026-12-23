PY ?= .venv/Scripts/python.exe
PORT ?= 8080
DB ?= data/plinth.db
TOKEN_FILE ?= data/plinth.token

.PHONY: venv install test lint scenarios bench seed serve compose-config compose-up compose-down

venv:
	python -m venv .venv
	$(PY) -m pip install -U pip
	$(PY) -m pip install -e ".[dev]"

install:
	$(PY) -m pip install -e ".[dev]"

test:
	$(PY) -m pytest tests -o addopts='' -q

lint:
	$(PY) -m pyflakes src tests scripts

# 需要先以 PLINTH_WORKERS=0 PLINTH_TARGETS_DIR=<dir> 启动服务（见 scripts/scenarios.py 文档串）
scenarios:
	$(PY) scripts/scenarios.py --base-url http://127.0.0.1:$(PORT) --token-file $(TOKEN_FILE) \
		--targets-dir $(dir $(DB))targets

# 需要先以 PLINTH_WORKERS=1 且调高限流阈值启动服务（见 scripts/bench.py 文档串）
bench:
	$(PY) scripts/bench.py --base-url http://127.0.0.1:$(PORT) --token-file $(TOKEN_FILE) \
		--concurrency 1,4,8

seed:
	PLINTH_DB=$(DB) $(PY) -m plinth.cli seed --tokens-file $(dir $(DB))demo_tokens.json

serve:
	PLINTH_DB=$(DB) $(PY) -m plinth.cli serve --host 127.0.0.1 --port $(PORT)

compose-config:
	docker compose config

compose-up:
	docker compose up --build -d

compose-down:
	docker compose down
