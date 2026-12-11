.PHONY: test vet fmt acceptance acceptance-full race-reconcile

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

race-reconcile:
	go test -race -count=1 ./internal/reconcile/...

# 块级分层对账验收：全量测试 + race + 128MiB 门限驱动（秒级）
acceptance:
	bash scripts/verify_reconcile.sh accept

# 真实 2×60GiB 全尺度验收（5 分钟时限/64MiB 内存/1.2 倍流量的实测证据）
acceptance-full:
	bash scripts/verify_reconcile.sh full
