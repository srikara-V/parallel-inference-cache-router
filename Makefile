.PHONY: compile build

compile:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative api/proto/cache.proto
	go run ./tools/splitproto

build:
	go build -o bin/router ./cmd/router
	go build -o bin/worker ./cmd/worker
