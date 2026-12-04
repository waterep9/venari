PY ?= .venv/Scripts/python.exe
PORT ?= 8080
BASE ?= http://127.0.0.1:$(PORT)

.PHONY: help install test lint seed run bench scenarios docker-build docker-up clean

help:
	@echo "install      创建虚拟环境并安装依赖"
	@echo "test         运行全部单元/集成测试"
	@echo "lint         pyflakes 静态检查"
	@echo "seed         写入 20 篇中文演示语料（索引 articles）"
	@echo "run          启动 HTTP 服务（后台刷新/合并/复制线程）"
	@echo "bench        基础压测（需先 make run）"
	@echo "scenarios    故障与并发演练（需先 make run）"
	@echo "docker-build 构建镜像"
	@echo "docker-up    启动 compose"

install:
	python -m venv .venv
	$(PY) -m pip install --proxy "" -e ".[dev]"

test:
	$(PY) -m pytest tests

lint:
	$(PY) -m pyflakes src tests scripts

seed:
	$(PY) -m venari --data data seed

run:
	$(PY) -m venari --data data serve --host 127.0.0.1 --port $(PORT)

bench:
	$(PY) scripts/bench.py --base-url $(BASE)

scenarios:
	$(PY) scripts/scenarios.py --base-url $(BASE)

docker-build:
	docker compose build

docker-up:
	docker compose up -d

clean:
	$(PY) -c "import shutil,pathlib;[shutil.rmtree(p, ignore_errors=True) for p in ['build','.pytest_cache']]"
