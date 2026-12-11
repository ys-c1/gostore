.PHONY: test verify

test:
	go test ./...

verify:
	bash scripts/verify.sh
