.PHONY: build test lint

VERSION=$(shell git describe --tags --dirty --always)

# The vttestserver of test/docker-compose.yml (its vtgate gRPC port).
VITESS_ADDRESS ?= localhost:33575
# The integration tests that run in CI. The older integration and acceptance
# tests stay skipped (VITESS_ADDRESS unset in the run above): they fail on main
# for reasons unrelated to this, so enabling them would turn CI red. These guard
# the start-GTID capture (#163) and must not be skipped.
GTID_TESTS = ^TestSource_(Snapshot_ChangesDuringSnapshotArrive|RestartAfterSwitchBeforeFirstCDCAck|CDC_MultiStatementTransaction|CDC_RestartAfterPartialTransactionAck|CDC_MultiRowEventOnOneShard|Teardown_EndsPromptlyAndLeaksNothing|Stop_PassthroughModeEndsCleanly|Stop_PassthroughModeDuringSnapshotEndsCleanly|Stop_DefaultBatchingIsUnchanged|CDC_KeyChangeRemovesTheOldRow|RestartBeforeFirstAckFailsClosed|CompositePrimaryKeyFailsClosed|KeyColumnNotUniqueFailsClosed|OrderingColumnNotUniqueFailsClosed|Snapshot_NonUniqueOrderingColumnPaging|KeyUniquenessUnknownFailsClosed|CDC_UniqueIndexDroppedMidRunFailsClosed|Snapshot_OrderingIndexDroppedMidRunFailsClosed|IndexMissingOnOneShardFailsClosed|Snapshot_CaseInsensitiveColumnUnshardedPagesCorrectly)$$

build:
	go build -ldflags "-X 'github.com/conduitio-labs/conduit-connector-vitess.version=${VERSION}'" -o conduit-connector-vitess cmd/connector/main.go

test:
	docker compose -f test/docker-compose.yml up --quiet-pull -d --wait
	go test $(GOTEST_FLAGS) ./...; ret=$$?; \
		if [ $$ret -eq 0 ]; then \
			echo "start-GTID tests (#163): against the vttestserver above"; \
			VITESS_ADDRESS=$(VITESS_ADDRESS) go test $(GOTEST_FLAGS) -run '$(GTID_TESTS)' ./source; ret=$$?; \
		fi; \
		if [ $$ret -eq 0 ]; then \
			echo "plugin end-to-end tests (#196): the built plugin source and destination over gRPC, against the vttestserver above"; \
			VITESS_ADDRESS=$(VITESS_ADDRESS) go test $(GOTEST_FLAGS) ./test/e2e; ret=$$?; \
		fi; \
		docker compose -f test/docker-compose.yml down; \
		exit $$ret

bench:
	go test -benchmem -run=^$$ -bench=. ./...

.PHONY: lint
lint:
	golangci-lint run

mockgen:
	mockgen -package mock -source destination/destination.go -destination destination/mock/destination.go
	mockgen -package mock -source source/source.go -destination source/mock/source.go

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy

.PHONY: fmt
fmt:
	gofumpt -l -w .

.PHONY: generate
generate:
	go generate ./...