test:
	go test ./...

race:
	go test -race -count=5 ./internal/conflict/ ./internal/xcluster/

acceptance:
	bash scripts/acceptance.sh

conflictcheck:
	go run ./cmd/conflictcheck --out artifacts/conflictcheck-report.json
