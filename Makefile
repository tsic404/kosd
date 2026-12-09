# Local entry points for the kosd kernel scaffold. CI runs `verify`, `lint`,
# `test`, `cover` and `integration`, one step per target.
#
# Nothing here pushes or publishes: the repository is the delivery.

SHELL := /bin/sh
GO ?= go
CONTROLLER_GEN_VERSION ?= v0.23.0
ENVTEST_K8S_VERSION ?= 1.37.0
ENVTEST_ASSETS ?= $(CURDIR)/bin/envtest
# The release publishes one sha512 sidecar per archive; hosts without coreutils
# can pass SHA512SUM="shasum -a 512".
SHA512SUM ?= sha512sum
PLATFORM := $(shell $(GO) env GOOS)-$(shell $(GO) env GOARCH)
ENVTEST_ARCHIVE := envtest-v$(ENVTEST_K8S_VERSION)-$(PLATFORM).tar.gz
ENVTEST_URL := https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v$(ENVTEST_K8S_VERSION)/$(ENVTEST_ARCHIVE)
ENVTEST_STAMP := $(ENVTEST_ASSETS)/.version
# Binaries a usable asset directory must provide; the re-download decision and
# the post-unpack check read this same list, so a partial unpack stays unusable.
ENVTEST_BINARIES := kube-apiserver etcd

.PHONY: all verify generate deepcopy manifests fmt-check vet lint test cover integration envtest-version envtest-assets clean

all: verify test

# verify fails when regenerating would change the tree, so the committed
# manifests cannot drift from the Go types they describe.
verify: generate fmt-check vet
	git diff --exit-code -- api config

generate: deepcopy manifests

deepcopy:
	$(GO) run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION) object paths=./api/...

manifests:
	$(GO) run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION) crd paths=./api/... output:crd:artifacts:config=config/crd

fmt-check:
	@unformatted=$$(gofmt -l $$(git ls-files '*.go')); \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt required for:"; echo "$$unformatted"; exit 1; \
	fi

vet:
	$(GO) vet ./...

lint: fmt-check vet

# The unit suite is every package a test binary imports, including the two
# commands the image publishes: their flag handling, validation and caller
# checks are product source and must count. It needs no API server, so a unit
# run stays fast and isolated.
UNIT_PACKAGES := ./api/... ./pkg/... ./cmd/...
test:
	$(GO) test $(UNIT_PACKAGES) -count=1

# Go's cover tool counts statements, not physical lines; the gate below compares
# the exact ratio before rounding, and README.md states the metric difference.
COVERAGE_THRESHOLD := 80
COVER_PROFILE := cover.out

# cover is the gate CI enforces: unit tests over UNIT_PACKAGES, then the exact
# statement ratio over the profile. Generated deepcopy code is excluded line by
# line (it is controller-gen output, not hand-written product source); every
# other production statement counts, including files no test loaded. The
# command packages' process tests live in tests/ and are not run here.
cover:
	$(GO) test $(UNIT_PACKAGES) -count=1 -coverprofile=$(COVER_PROFILE) -covermode=count
	@echo "coverage scope: statements in $(UNIT_PACKAGES); zz_generated.deepcopy.go (controller-gen output) excluded; tests/ excluded"
	@awk -v threshold=$(COVERAGE_THRESHOLD) 'NR > 1 && $$1 !~ /zz_generated\.deepcopy\.go:/ { statements += $$2; if ($$3 > 0) covered += $$2 } END { if (statements == 0) { print "coverage gate failed: no statements measured"; exit 1 } printf "unit coverage: %d/%d statements = %.2f%% (threshold %d%%)\n", covered, statements, 100 * covered / statements, threshold; if (covered * 100 < threshold * statements) { print "coverage gate failed"; exit 1 } }' $(COVER_PROFILE)

# integration starts a real API server (kube-apiserver and etcd) for the
# properties that need cluster-wide identity, admission or audit, plus the two
# built-binary process cases; it is evidence of its own and never counts
# toward the unit coverage rate.
integration: envtest-assets
	KUBEBUILDER_ASSETS="$(ENVTEST_ASSETS)" $(GO) test ./tests/... -count=1 -v

# envtest-version is the only place the pinned control-plane version is written
# down: CI reads it for the cache key, so the two cannot drift apart.
envtest-version:
	@echo $(ENVTEST_K8S_VERSION)

# envtest-assets unpacks the pinned control plane only after the published
# sha512 matches. The stamp is written last, and only once both binaries are
# executable: a failed unpack leaves no ready marker, so the next run re-downloads.
envtest-assets:
	@set -e; \
	has_binaries() { \
		for b in $(ENVTEST_BINARIES); do [ -x "$(ENVTEST_ASSETS)/$$b" ] || return 1; done; \
	}; \
	if [ "$$(cat "$(ENVTEST_STAMP)" 2>/dev/null)" = "$(ENVTEST_K8S_VERSION)" ] && has_binaries; then \
		exit 0; \
	fi; \
	echo "downloading $(ENVTEST_URL)"; \
	tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	curl -fsSL "$(ENVTEST_URL)" -o "$$tmp/$(ENVTEST_ARCHIVE)"; \
	curl -fsSL "$(ENVTEST_URL).sha512" -o "$$tmp/$(ENVTEST_ARCHIVE).sha512"; \
	want=$$(cut -d' ' -f1 "$$tmp/$(ENVTEST_ARCHIVE).sha512"); \
	got=$$($(SHA512SUM) "$$tmp/$(ENVTEST_ARCHIVE)" | cut -d' ' -f1); \
	if [ -z "$$want" ] || [ "$$want" != "$$got" ]; then \
		echo "sha512 mismatch for $(ENVTEST_ARCHIVE)" >&2; \
		exit 1; \
	fi; \
	rm -rf "$(ENVTEST_ASSETS)"; \
	mkdir -p "$(ENVTEST_ASSETS)"; \
	tar -xzf "$$tmp/$(ENVTEST_ARCHIVE)" -C "$(ENVTEST_ASSETS)" --strip-components=2 "controller-tools/envtest"; \
	if ! has_binaries; then \
		echo "envtest assets incomplete: $(ENVTEST_BINARIES) must be executable under $(ENVTEST_ASSETS)" >&2; \
		exit 1; \
	fi; \
	printf '%s\n' "$(ENVTEST_K8S_VERSION)" > "$(ENVTEST_STAMP)"

clean:
	rm -rf bin cover.out
