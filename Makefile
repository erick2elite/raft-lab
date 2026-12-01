.PHONY: run test race vet fmt build demo clean

run:
	go run ./cmd/raft-lab

test:
	go test -v ./...

race:
	go test -race -v ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

build:
	go build -o bin/raft-lab ./cmd/raft-lab

demo:
	rm -rf ./data
	go run ./cmd/raft-lab -nodes 5 -addr :8080 -data ./data

clean:
	rm -rf ./bin ./data
