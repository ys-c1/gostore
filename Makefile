test:
	go test ./...

accept:
	bash scripts/verify.sh

.PHONY: test accept
