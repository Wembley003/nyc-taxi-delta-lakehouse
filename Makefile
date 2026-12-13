VENV := .venv
PY := $(VENV)/bin/python
export TMPDIR := $(CURDIR)/tmpbuild

.PHONY: setup run stream-demo test terraform-validate clean

setup: ## Create venv and install dependencies (needs ~350 MB for PySpark)
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q --upgrade pip setuptools wheel
	curl -L -C - -o pyspark-3.5.3.tar.gz https://files.pythonhosted.org/packages/9a/90/cb80c8cf194958ab9a3242851c62fa5aef1a0b42f2d9642f1e2eca098005/pyspark-3.5.3.tar.gz
	$(VENV)/bin/pip install -q --no-build-isolation ./pyspark-3.5.3.tar.gz
	$(VENV)/bin/pip install -q -r requirements.txt
	# Delta Lake jars: pip's delta-spark resolves them from Maven on every
	# start (fails on flaky networks), so download once and copy them into
	# the PySpark jars/ dir, where the gateway JVM picks them up at launch.
	mkdir -p jars
	curl -sL -C - -o jars/delta-spark_2.12-3.2.1.jar https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar
	curl -sL -C - -o jars/delta-storage-3.2.1.jar https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar
	cp jars/*.jar $(VENV)/lib/python3.12/site-packages/pyspark/jars/

run: ## Full batch pipeline: Bronze -> Silver -> Gold + quality gates
	SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH=src $(PY) -m taxi_lakehouse.pipeline

stream-demo: ## Kafka-style demo: produce 200 JSON events, stream them into Delta
	$(PY) scripts/produce_stream_events.py --events 200 --batches 4
	PYTHONPATH=src $(PY) -c "from taxi_lakehouse.spark import build_spark; from taxi_lakehouse.streaming import stream_trip_events; s=build_spark('stream-demo'); df=stream_trip_events(s,'data/stream_in'); print('bronze_stream rows:', df.count()); s.stop()"

test: ## pytest (unit + end-to-end on a 5k-row sample)
	PYTHONPATH=src $(PY) -m pytest -q

terraform-validate: ## Validate the AWS IaC (no credentials needed)
	cd terraform && terraform init -backend=false -input=false >/dev/null && terraform validate && terraform fmt -check -diff

clean: ## Remove generated lakehouse, outputs and stream files
	rm -rf lakehouse outputs data/stream_in
