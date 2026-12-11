test:
	go test ./...

# 墙钟验收：真实 goroutine 集群 + 200ms 抖动网络，验证 5s 内选主、零失败、8MB 内存。
test-wall:
	RAFTELECT_WALL=1 go test ./internal/raftelect/ -v -count=1

test-race:
	go test ./... -race
