.PHONY: test verify accept

test:
	go test ./...

# 日志匹配任期不符事故（索引 1200 / 300 条已提交记录）的一键验收：
# gofmt/vet/全仓库测试/-race/基准/8 道量化门禁，约 1 分钟。
verify:
	bash scripts/verify_logmatch.sh

accept: verify
