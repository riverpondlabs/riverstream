.PHONY: build test race vet lint fmt tidy docker clean

build:
	go build -o bin/ ./cmd/...

docker:
	docker build -t riverstream .

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

lint:
	golangci-lint run

fmt:
	gofmt -l -w .
	goimports -l -w .

tidy:
	go mod tidy

clean:
	rm -rf bin/
