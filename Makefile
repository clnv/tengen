.PHONY: build generate test race vet check

build:
	go build ./cmd/tengen ./examples/noop ./examples/http ./benchmark/verify

generate:
	go tool buf lint
	go tool buf generate

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: generate test vet
