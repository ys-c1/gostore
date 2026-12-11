.PHONY: test acceptance verify member-demo

test:
	go test ./...

# 题面一键验收：静态检查 + 全量测试 + 核心 race + 基准 + 量化驱动与报告。
acceptance:
	bash scripts/acceptance.sh

# 兼容惯例入口。
verify:
	bash scripts/verify.sh

member-demo:
	go run ./cmd/store member
