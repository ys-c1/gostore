.PHONY: test vet fmt accept

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w internal cmd

# 向量时钟因果修复的完整验收闸门（含 -race、基准、独立驱动与 16MiB RSS 闸门）
accept:
	bash scripts/verify_vclock.sh
