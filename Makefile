test:
	go test ./...

race:
	go test -race ./...

acceptance:
	bash scripts/acceptance.sh

votecheck:
	go run ./cmd/votecheck --out artifacts/votecheck-report.json
