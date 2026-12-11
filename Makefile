.PHONY: test race verify acceptance failoververify demo

test:
	go test ./...

race:
	CGO_ENABLED=1 go test -race -count=1 ./internal/failover/...

verify:
	bash scripts/verify.sh

acceptance:
	bash scripts/acceptance.sh

failoververify:
	go run ./cmd/failoververify --out artifacts/failover-report.json

demo:
	go run ./cmd/store failover
