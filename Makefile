-include .env

.PHONY: benchmark
benchmark: test-up
	AWS_ENDPOINT_URL=http://localhost:$$(./versitygw.sh port versitygw-test) go test -bench . ./...

.PHONY: build-docker
build-docker:
	docker build --platform linux/arm64 -t uptime .

.PHONY: clean-all
clean-all: test-down

.PHONY: cover
cover:
	go tool cover -html cover.out

.PHONY: fmt
fmt:
	goimports -w -local `head -n 1 go.mod | sed 's/^module //'` .

.PHONY: lint
lint:
	golangci-lint run

.PHONY: test
test: test-up
	AWS_ENDPOINT_URL=http://localhost:$$(./versitygw.sh port versitygw-test) go test -coverprofile cover.out -shuffle on ./...

.PHONY: test-down
test-down:
	./versitygw.sh down

# Starts this checkout's versitygw for the tests in the background, unless it's already running.
# Each checkout gets its own port, so tests in parallel worktrees don't share one.
# It keeps running after the tests, until make test-down.
.PHONY: test-up
test-up:
	@./versitygw.sh up
