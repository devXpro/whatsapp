.PHONY: test integration lint vuln vendor check fuzz build-budget vendor-guard

# Unit tests: no Docker, no network (WhatsApp is faked; no test connects to WhatsApp).
test:
	go test -race ./...

# The Mongo suites (build tag integration), in a throwaway mongo:8.0 container (Docker), or on the server named by
# WHATSAPP_TEST_MONGO.
integration:
	go test -race -tags integration ./...

lint:
	golangci-lint run --build-tags integration ./...

# Known vulnerabilities in what the binary uses (needs the Go vulnerability database, over the network).
vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...

# Refresh vendor/ after a dependency change. Anything under vendor/ needs an entry in docs/BUMP.md (see vendor-guard).
vendor:
	go mod tidy
	go mod vendor

# The vendor guard on the commits since BASE (default main): vendor/ or the whatsmeow pin changed means a new entry in
# docs/BUMP.md. Its own tests run first.
vendor-guard:
	.github/scripts/vendor-guard-test.sh
	.github/scripts/vendor-guard.sh $(or $(BASE),main) HEAD

# The hub's full module check: static rules, docker build, a sandboxed run and the conformance suite.
# FAMILY_HUB is a family-hub checkout at v1.24.0 or later.
check:
	go -C $(FAMILY_HUB) run ./cmd/hubctl module check $(CURDIR)

# Every fuzz target under internal/, FUZZTIME each (default 30s, at most 60s). Crashers land in testdata/fuzz.
fuzz:
	.github/scripts/fuzz.sh

# The module image build under the hub deployer's builder limits (2 GiB, 2 CPUs); fails above 1 GiB or 5 min. Docker.
build-budget:
	.github/scripts/build-budget.sh .
