PROTOC_GEN_GO := $(GOPATH)/bin/protoc-gen-go
PROTO_DIR := proto
GO_OUT := .

cluster_proto:
	@echo "Generating Go code from cluster proto files..."
	protoc --go_out=. --go-grpc_out=. ./protos/cluster/cluster.proto

job_proto:
	@echo "Generating Go code from job proto files..."
	protoc --go_out=. --go-grpc_out=. ./protos/job/job.proto

accounting_proto:
	@echo "Generating Go code from accounting proto files..."
	protoc --go_out=. --go-grpc_out=. ./protos/accounting/accounting.proto

deps:
	@echo "Installing dependencies..."
	go mod tidy

build:
	go build -o bin/app ./cmd/agent/app

.PHONY: proto deps build
