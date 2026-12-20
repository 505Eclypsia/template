-include .env
export

.PHONY: generate migrate migrate-down migrate-status run test test-integration lint

generate:
	go tool oapi-codegen -generate types,chi-server -package api -o internal/generated/api/api.gen.go contracts/openapi/trip-service.openapi.yaml
	mkdir -p bin
	go build -o bin/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go
	go build -o bin/protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc
	protoc --plugin=protoc-gen-go=./bin/protoc-gen-go --plugin=protoc-gen-go-grpc=./bin/protoc-gen-go-grpc --go_out=internal/generated --go_opt=paths=source_relative --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative -I contracts/proto contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
	go generate ./...

migrate:
	goose -dir ./migrations postgres "$$DATABASE_URL" up

migrate-down:
	goose -dir ./migrations postgres "$$DATABASE_URL" down

migrate-status:
	goose -dir ./migrations postgres "$$DATABASE_URL" status

run:
	go run ./cmd/service $(ARGS)

test:
	go test -race -coverprofile=coverage.out -coverpkg=./internal/domain/...,./internal/usecase/... ./...
	go tool cover -func=coverage.out

test-integration:
	go test -tags=integration -race -v ./internal/...

lint:
	golangci-lint run ./...