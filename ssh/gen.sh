#!/bin/bash
protoc -I ssh/ \
  --go_out=./ssh --go_opt=paths=source_relative \
  --go-grpc_out=./ssh --go-grpc_opt=paths=source_relative \
  ssh/*.proto
