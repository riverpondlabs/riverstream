.PHONY: build test race vet lint fmt tidy clean

build:
	go build -o bin/ ./cmd/...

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
