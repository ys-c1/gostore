.PHONY: test acceptance vet fmt

test:
	go test -count=1 ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

# 旁听节点不计票修复的一键量化验收（7 道门禁 + 全量测试 + race + CLI 演示）。
acceptance:
	bash scripts/acceptance.sh
