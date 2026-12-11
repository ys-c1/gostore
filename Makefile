.PHONY: test race vet acceptance

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./internal/crossdc/... ./internal/lagmon/... ./internal/health/... ./internal/replicate/... ./internal/failover/...

vet:
	go vet ./...

acceptance:
	bash scripts/acceptance.sh
