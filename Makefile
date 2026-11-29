.PHONY: build test race vet lint fmt tidy fuzz vuln check docker clean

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

fuzz:
	go test -run='^$' -fuzz=FuzzParse -fuzztime=30s ./record

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@latest ./...

check: build vet test

fmt:
	gofmt -l -w .
	goimports -l -w .

tidy:
	go mod tidy

clean:
	rm -rf bin/
