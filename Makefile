.PHONY: test verify accept fmt vet

test:
	go test ./...

fmt:
	gofmt -l internal cmd

vet:
	go vet ./...

verify accept:
	bash scripts/verify_verify.sh
