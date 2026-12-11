.PHONY: test lease-accept

test:
	go test ./...

# 领导租约过期写分叉修复的一键量化验收（静态检查/全量测试/-race/9 道门禁/报告）。
lease-accept:
	bash scripts/lease_verify.sh
