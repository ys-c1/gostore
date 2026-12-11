test:
	go test ./...

race:
	go test -race ./...

acceptance:
	bash scripts/acceptance.sh

xsyncverify:
	go run ./cmd/xsyncverify --rounds 300 --boundary-rounds 300 --out artifacts/xcluster-report.json
