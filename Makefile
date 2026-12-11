.PHONY: test accept verify

test:
	go test ./...

accept verify:
	bash scripts/verify.sh
