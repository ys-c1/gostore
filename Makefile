.PHONY: test acceptance

test:
	go test ./...

acceptance:
	bash scripts/verify.sh
