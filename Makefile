.PHONY: test race vet mergeverify demo acceptance verify

test:
	go test -count=1 ./...

race:
	CGO_ENABLED=1 go test -race -count=1 ./internal/merge/...

vet:
	go vet ./...

mergeverify:
	go run ./cmd/mergeverify --out artifacts/merge-report.json

demo:
	go run ./cmd/store merge

acceptance verify:
	bash scripts/verify.sh
