VERSION=$(shell git describe --tags --dirty)
REPO ?= planetlabs
REPO_PATH ?= datalake
IMAGE="$(REPO)/$(REPO_PATH):$(VERSION)"
TEST_NET=datalake-test
TEST_PG=datalake-test-postgres
TEST_RUN=docker run --rm -t --network $(TEST_NET) \
	-e DATALAKE_TEST_POSTGRES_DSN=postgresql://postgres:postgres@$(TEST_PG)/postgres

.PHONY: docker # build the docker container
docker: version
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE) .

.PHONY: dev  # Open a developer shell in the docker env
dev: docker
	docker run --rm -it -v $$PWD:/opt --entrypoint /bin/bash $(IMAGE)

.PHONY: postgres  # Start the postgres server that the tests use
postgres:
	@docker network inspect $(TEST_NET) >/dev/null 2>&1 \
		|| docker network create $(TEST_NET) >/dev/null
	@docker inspect $(TEST_PG) >/dev/null 2>&1 \
		|| docker run -d --name $(TEST_PG) --network $(TEST_NET) \
			-e POSTGRES_PASSWORD=postgres postgres:17 >/dev/null
	@until docker exec $(TEST_PG) pg_isready -U postgres -h localhost >/dev/null 2>&1; do sleep 1; done

test-client: docker
	docker run --rm -t --entrypoint tox $(IMAGE) -c /opt/client/tox.ini

test-ingester: docker postgres
	$(TEST_RUN) --entrypoint pytest $(IMAGE) /opt/ingester -svvx

test-api: docker postgres
	$(TEST_RUN) --entrypoint pytest $(IMAGE) /opt/api -svvx

testp-client: docker
	docker run --rm -t --entrypoint /bin/bash $(IMAGE) -c "cd /opt/client && pytest -svvx -n auto"

testp-ingester: docker postgres
	$(TEST_RUN) --entrypoint pytest $(IMAGE) /opt/ingester -svvx -n auto

testp-api: docker postgres
	$(TEST_RUN) --entrypoint pytest $(IMAGE) /opt/api -svvx -n auto

.PHONY: test  # Run the tests
test:
	echo VERSION=$(VERSION)
	$(MAKE) test-client
	$(MAKE) test-ingester
	$(MAKE) test-api

.PHONY: testp  # Run all tests in parallel with pytest-xdist
testp: docker postgres
	$(TEST_RUN) --entrypoint /bin/bash $(IMAGE) -c "\
		set -e && \
		echo '==> Running client tests...' && \
		cd /opt/client && pytest -svvx -n auto && \
		echo '==> Running ingester tests...' && \
		cd /opt/ingester && pytest -svvx -n auto && \
		echo '==> Running API tests...' && \
		cd /opt/api && pytest -svvx -n auto && \
		echo '==> All tests passed!'"

.PHONY: push
push:
	docker push $(IMAGE)

clean:
	rm -rf version.txt
	-docker rm -f $(TEST_PG) >/dev/null 2>&1
	-docker network rm $(TEST_NET) >/dev/null 2>&1

.PHONY: version
version:
	@test -f version.txt \
		|| echo $(VERSION) | tee version.txt

.PHONY: help  # Generate list of targets with descriptions
help:
	@grep '^.PHONY: .* #' Makefile | sed 's/\.PHONY: \(.*\) # \(.*\)/  \1: \2/' | expand -t20
