SHELL := /bin/sh
TERRAFORM ?= terraform

BIN_DIR := .build/bin
GIT_COMMON_DIR := $(shell git rev-parse --path-format=absolute --git-common-dir 2>/dev/null)
SESSIONLESS_GO_CACHE_ROOT ?= $(if $(GIT_COMMON_DIR),$(GIT_COMMON_DIR)/sessionless-go-cache,$(CURDIR)/.build/cache)
GO_CACHE_DIR := $(SESSIONLESS_GO_CACHE_ROOT)/go-build
GO_MOD_CACHE_DIR := $(SESSIONLESS_GO_CACHE_ROOT)/go-mod
GO_TMP_DIR := $(CURDIR)/.build/tmp
COMPONENTS := control-api web-bff reconciler telegram-sender telegram-fake oidc-fake worker-runtime attached-worker attached-worker-admin schema-migrate schema-inspect schema-backfill ready-expiry-repair preprod-reset deployment-lock registry-gc release-notes github-release web-bootstrap session-delete
GO_PACKAGE_PATTERNS := ./cmd/... ./internal/... ./migrations/...
WEB_DIR := web
WEB_BUILD_DIR := $(WEB_DIR)/build
WEB_EMBED_DIR := internal/webstatic/dist
PLAYWRIGHT_INSTALL_ARGS ?= chromium
VERSION ?= dev
COMMIT ?= $(shell git rev-parse HEAD 2>/dev/null || printf unknown)
BUILT_AT ?= $(shell git show -s --format=%cI HEAD 2>/dev/null || printf unknown)
export GOCACHE := $(GO_CACHE_DIR)
export GOMODCACHE := $(GO_MOD_CACHE_DIR)
export GOTMPDIR := $(GO_TMP_DIR)
export GOTELEMETRY := off
LDFLAGS := -s -w \
	-X gitcode.com/urandon/sessionless/internal/buildinfo.Version=$(VERSION) \
	-X gitcode.com/urandon/sessionless/internal/buildinfo.Commit=$(COMMIT) \
	-X gitcode.com/urandon/sessionless/internal/buildinfo.BuiltAt=$(BUILT_AT)

.PHONY: help prepare go-cache-status go-cache-clean go-cache-policy-test tools web-tools go-package-layout generate fmt fmt-check lint test build dockerless-build attached-worker-build attached-worker-package-test attached-worker-crash-integration attached-worker-active-crash-integration attached-worker-security-gate attached-worker-security-ydb-gate attached-worker-joined-provider-ydb-gate attached-worker-native-integration attached-worker-rootless-integration docs-check readme-visual-preview web-install web-openapi-check web-check web-build web-stage web-ci web-browser-install web-browser-test integration ydb-integration local-integration e2e-local e2e-local-dockerless attached-worker-oci-integration attached-worker-oci-linux-rootless-ci provider-conformance provider-conformance-fuzz ci image-publication-test image-publish-policy-test registry-gc-policy-test release-policy-test local-stand-policy-test dockerless-stand-policy-test budget-policy-test web-deployment-policy-test terraform-ci cloudflare-edge-ci \
	cloud-web-smoke cloud-web-smoke-test attached-worker-experiment-plan attached-worker-experiment-test \
	serverless-egress-conformance \
	compose-config images dev-up dev-seed migrate-local migration-status partition-status partition-backfill ready-expiry-repair ready-expiry-repair-test cloud-app-reset-plan cloud-app-reset session-delete-request session-delete-plan session-delete session-hold session-release-hold \
	worker-once web-bootstrap dev-down dev-reset dockerless-up dockerless-status dockerless-worker-once dockerless-logs dockerless-down repowise-install repowise-index repowise-update repowise-status repowise-doctor repowise-mcp repowise-mcp-smoke repowise-evaluate repowise-stop repowise-uninstall-plan repowise-uninstall repowise-policy-test clean

help:
	@printf '%s\n' \
		'make attached-worker-experiment-plan print the offline #129 draft; no cloud execution' \
		'make attached-worker-experiment-test validate the offline plan and existing cadence regressions' \
		'make attached-worker-admin ARGS="..." operator-only private enrollment/rotation handoff' \
		'make attached-worker-setup ARGS="..." native private setup without service installation/activation' \
		'make go-cache-status show shared Go cache and worktree-local output paths' \
		'make go-cache-clean  remove the repository-shared Go cache after builds stop' \
		'make go-cache-policy-test validate shared-cache and worktree isolation' \
		'make observability-config-check validate offline YAML observability policy (no cloud calls)' \
		'make observability-config-render render a private, non-deployable preview by default' \
		'make observability-config-test run focused offline parser/export/drift tests' \
		'make observability-canary-render export the offline synthetic canary plan; never sends' \
		'make observability-canary-schema export closed canary policy and binding schemas' \
		'make ops-signal-test verify content-free operational boundaries offline' \
		'make ops-signal-unit-test run the smaller isolated operational-signal suites' \
		'make tools          validate every pinned developer tool' \
		'make docs-check     validate local Markdown links, anchors, images, and discoverability' \
		'make readme-visual-preview serve the built WebUI with a read-only deterministic fixture' \
		'make web-ci         install locked WebUI dependencies and run deterministic checks/build' \
		'make web-browser-install install the pinned Chromium browser runtime' \
		'make web-browser-test run the separately gated Playwright and axe suites' \
		'make web-produced-citations-test render actual controlled SEARCH history in Chromium' \
		'make generate       run Go generators' \
		'make test           formatting, static analysis, unit tests, race detector' \
		'make test-mcp-offline verify synthetic joined TLS/Store MCP flow; no public traffic' \
		'make test-search-offline verify synthetic queued Web SEARCH flow; no public traffic' \
		'make build          build all component binaries' \
		'make dockerless-build build only native binaries used by the Dockerless stand' \
		'make dockerless-web-build build the optional native WebUI/BFF explicitly' \
		'make dockerless-web-up start the explicitly configured native Web BFF' \
		'make dockerless-web-down stop only the owned native Web BFF' \
		'make local-profile-validate-build build the read-only operator template checker' \
		'make local-profile-prepare-build build the explicit fresh private-profile preparer' \
		'make attached-worker-build build the native attached-worker without WebUI tooling' \
		'make attached-worker-package-test run focused package and CLI race/shuffle tests' \
		'make attached-worker-receipt-session-test verify offline session-bound receipt lifecycle' \
		'make attached-worker-prepared-invocation-test verify single-owner prepared execution lifecycle' \
		'make attached-worker-crash-integration run opt-in exact-binary crash/reconnect fixture' \
		'make attached-worker-active-crash-integration run test-binary active-crash fencing fixture' \
		'make attached-worker-security-gate run the two-owner and recovery race gate' \
		'make attached-worker-security-ydb-gate run the two-owner YDB authority gate against migrated YDB' \
		'make attached-worker-joined-provider-ydb-gate run the focused test-only provider daemon/receipt gate' \
		'make attached-worker-native-integration run an opt-in test-owned user-service lifecycle' \
		'make attached-worker-rootless-integration run an opt-in Linux rootless user-service lifecycle' \
		'make integration    run foundation integration tests' \
		'make ydb-integration run YDB Local schema and concurrency tests' \
		'make run-explanation-ydb-gate prove bounded participant reads/writers using true data transactions' \
		'make local-integration run YDB/S3/SQS/Telegram adapter tests against the local stand' \
		'make e2e-local      run the deterministic two-tenant black-box slice' \
		'make e2e-local-dockerless run the same slice with host processes and no Docker' \
		'make attached-worker-oci-integration run the opt-in real Docker Engine isolation matrix' \
		'make attached-worker-oci-linux-rootless-ci run the pinned Linux rootless release gate' \
		'make provider-conformance run the credential-free harness/provider registry fixtures' \
		'make serverless-egress-conformance verify the test-only prepared authority/egress seam; no cloud or provider' \
		'make provider-conformance-fuzz run the bounded native harness parser fuzz gates' \
		'make image-publication-test validate immutable image publication guards' \
		'make image-publish-policy-test validate explicit credentialed publication intent' \
		'make registry-gc-policy-test validate deployment-aware registry cleanup guards' \
		'make release-policy-test validate tag provenance, release assets, workflow, and IAM guards' \
		'make local-stand-policy-test validate bounded local logging, YDB readiness, and reset guards' \
		'make dockerless-stand-policy-test validate native orchestration safety and Docker isolation' \
		'make terraform-ci   validate Terraform, run a mocked Web plan, and enforce policies' \
		'make cloud-web-smoke-test credential-free selected-login cloud smoke fixtures' \
		'make cloud-web-smoke run non-destructive cloud Web checks only under approved rollout authority' \
		'make cloudflare-edge-ci test and dry-run bundle the Telegram edge Worker' \
		'make images         build control-plane and worker images' \
		'make dev-up         start, initialize, migrate, seed, and verify the local stand' \
		'make dev-seed       idempotently load synthetic local fixtures' \
		'make migrate-local  apply embedded YDB migrations' \
		'make migration-status inspect Goose and checksum state' \
		'make partition-status inspect physical keys and partition settings as JSON' \
		'make partition-backfill populate lifecycle indexes and mark their cutover' \
		'make ready-expiry-repair ARGS="..." plan/apply metadata repair for one authorized exact locator' \
		'make ready-expiry-repair-test run offline operator CLI/store race tests; no database startup' \
		'make cloud-app-reset-plan inspect the exact guarded cloud-dev reset target' \
		'make cloud-app-reset execute the typed-confirmed cloud-dev application reset' \
		'make session-delete-request record an owner-authorized deletion request' \
		'make session-delete-plan print the bounded exact-object deletion plan' \
		'make session-delete execute the exact typed-confirmed session deletion' \
		'make session-hold set a durable legal hold on one session' \
		'make session-release-hold release a durable legal hold on one session' \
		'make worker-once    consume at most one admitted run with the deterministic harness' \
		'make web-bootstrap  create an audited, confirmed cloud-dev Web membership' \
		'make dev-down       stop the local stack' \
		'make dev-reset      guarded deletion of local Compose volumes' \
		'make dockerless-up  start the host-process stand (requires YDBD_PATH)' \
		'make dockerless-status show only processes owned by the Dockerless stand' \
		'make dockerless-down gracefully stop only owned host processes' \
		'make repowise-index opt-in local RepoWise index (research/development only)' \
		'make repowise-mcp   opt-in local RepoWise stdio MCP (research/development only)' \
		'make repowise-policy-test validate the optional RepoWise boundary'

tools:
	@./scripts/check-tools.sh

web-tools:
	@./scripts/check-tools.sh web

go-package-layout:
	@unexpected=$$(find . \
		\( -path './.git' -o -path './.build' -o -path './.gitcode' -o -path '*/node_modules' \) -prune -o \
		-type f -name '*.go' -print | \
		grep -Ev '^\./(cmd|internal|migrations|test)/' || true); \
	if [ -n "$$unexpected" ]; then \
		printf 'Go files outside the explicit package roots:\n%s\n' "$$unexpected"; \
		printf 'Update GO_PACKAGE_PATTERNS so project packages cannot be skipped.\n'; \
		exit 1; \
	fi

prepare:
	@mkdir -p "$(GO_CACHE_DIR)" "$(GO_MOD_CACHE_DIR)" "$(GO_TMP_DIR)"

go-cache-status:
	@printf '%s\n' \
		'GOCACHE=$(GO_CACHE_DIR)' \
		'GOMODCACHE=$(GO_MOD_CACHE_DIR)' \
		'GOTMPDIR=$(GO_TMP_DIR)' \
		'BIN_DIR=$(abspath $(BIN_DIR))'

go-cache-clean:
	@test "$(origin SESSIONLESS_GO_CACHE_ROOT)" = "file" || { \
		printf '%s\n' 'refusing to clean an overridden shared Go cache' >&2; \
		exit 1; \
	}
	@set -eu; \
	common_dir=$$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null) || { \
		printf '%s\n' 'refusing to clean a shared Go cache outside a Git worktree' >&2; \
		exit 1; \
	}; \
	test -n "$$common_dir" || exit 1; \
	cache_root="$$common_dir/sessionless-go-cache"; \
	test ! -L "$$cache_root" || { \
		printf 'refusing to clean symlinked shared cache: %s\n' "$$cache_root" >&2; \
		exit 1; \
	}; \
	rm -rf "$$cache_root"

go-cache-policy-test:
	@./scripts/test-go-worktree-cache-policy.sh

ATTACHED_WORKER_EXPERIMENT_MANIFEST ?= docs/experiments/attached-worker-transport-draft.json

attached-worker-experiment-plan: prepare
	@go run ./cmd/attached-worker-experiment -manifest "$(ATTACHED_WORKER_EXPERIMENT_MANIFEST)"

attached-worker-experiment-test: prepare
	go test -race -count=1 -shuffle=on ./cmd/attached-worker-experiment ./internal/attachedworkerexperiment ./internal/attachedworkertransport ./internal/attachedworkerdaemontransport

generate: prepare go-package-layout
	go generate $(GO_PACKAGE_PATTERNS)

fmt:
	gofmt -w $$(find . \
		\( -path './.git' -o -path './.build' -o -path './.gitcode' -o -path '*/node_modules' \) -prune -o \
		-name '*.go' -type f -print)

fmt-check:
	@./scripts/check-format.sh

lint: prepare go-package-layout
	go vet $(GO_PACKAGE_PATTERNS)

test:
	$(MAKE) test-ordinary
	$(MAKE) test-connected

.PHONY: test-ordinary test-ordinary-ci-base test-ordinary-ci-tail test-ordinary-ci-failure-source test-connected test-mcp-offline test-search-offline
test-ordinary: prepare fmt-check lint
	go test -race -count=1 -timeout=15m -skip='^(TestLocal|TestOwned|TestPrivate)' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^(TestOwned|TestPrivate)' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocalCompaction' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocal' -skip='^TestLocal(Session|Compaction)' $(GO_PACKAGE_PATTERNS)

# CI-only complement; local/release test-ordinary above remains complete.
test-ordinary-ci-base: prepare fmt-check lint
	go test -race -count=1 -timeout=15m -skip='^(TestLocal|TestOwned|TestPrivate)' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^(TestOwned|TestPrivate)' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocalCompaction' $(GO_PACKAGE_PATTERNS)

test-ordinary-ci-tail: prepare
	go test -race -count=1 -timeout=15m -run='^TestLocalTerminal' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocal' -skip='^TestLocal(Session|Compaction|Terminal|Failure|Source)' $(GO_PACKAGE_PATTERNS)

# CI schedules this unchanged complete family after MCP and Worker in go-runtime.
test-ordinary-ci-failure-source: prepare
	go test -race -count=1 -timeout=15m -run='^TestLocal(Failure|Source)' $(GO_PACKAGE_PATTERNS)

test-connected: prepare
	go test -race -count=1 -timeout=15m -run='^TestLocalSessionTerminal' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocalSessionWorker' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocalSessionCredentialed' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocalSession' -skip='^TestLocalSession(Terminal|Worker|Credentialed)' $(GO_PACKAGE_PATTERNS)
	$(MAKE) test-mcp-offline
	$(MAKE) test-search-offline

# CI gives Terminal its own job, retains Worker after MCP in go-runtime, and
# runs Credentialed then the complement separately. SEARCH has its own job.
.PHONY: test-connected-ci test-connected-worker-ci test-connected-remainder-ci
test-connected-ci: prepare
	go test -race -count=1 -timeout=15m -run='^TestLocalSessionTerminal' $(GO_PACKAGE_PATTERNS)

test-connected-remainder-ci: prepare
	go test -race -count=1 -timeout=15m -run='^TestLocalSessionCredentialed' $(GO_PACKAGE_PATTERNS)
	go test -race -count=1 -timeout=15m -run='^TestLocalSession' -skip='^TestLocalSession(Terminal|Worker|Credentialed)' $(GO_PACKAGE_PATTERNS)

test-connected-worker-ci: prepare
	go test -race -count=1 -timeout=15m -run='^TestLocalSessionWorker' $(GO_PACKAGE_PATTERNS)

# The three overlay destinations must be absent, including dangling symlinks.
# Neither production source nor the RED-only mutation overlay is replaced here.
test-search-offline: prepare
	test ! -e internal/localloopback/search_offline_fixture.go && test ! -L internal/localloopback/search_offline_fixture.go
	test ! -e internal/providerloopsession/search_offline_fixture.go && test ! -L internal/providerloopsession/search_offline_fixture.go
	test ! -e internal/worker/search_offline_fixture.go && test ! -L internal/worker/search_offline_fixture.go
	search_fixture_format=$$(gofmt -l internal/localloopback/testdata/search_offline_fixture.go.txt internal/providerloopsession/testdata/search_offline_fixture.go.txt internal/worker/testdata/search_offline_fixture.go.txt) && test -z "$$search_fixture_format"
	go build -overlay= -tags= ./internal/localloopback ./internal/providerloopsession ./internal/worker
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOfflineFailureTails' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOffline(NormalQueued|ActiveBorrow)' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOffline(TwoProductive|IdentityV2Revision)' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOffline(CurrentAuthority|SourceAndCallerClosure)' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOfflineCitations(OriginalProducer|CurrentIdentityV2)' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOfflineCitationsTwoSearchOriginalProducer$$' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOfflineCitations' -skip='^TestLocalSessionWebSearchOfflineCitations(OriginalProducer|CurrentIdentityV2|TwoSearchOriginalProducer$$)' ./internal/ydbstore
	go test -race -count=1 -shuffle=194195 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOffline' -skip='^TestLocalSessionWebSearchOffline(FailureTails|NormalQueued|ActiveBorrow|TwoProductive|IdentityV2Revision|CurrentAuthority|SourceAndCallerClosure|Citations)' ./internal/ydbstore

# Additive test instrumentation only: neither normal Go package exposes a
# resolver/dialer/CA override. The overlay must never replace an existing file.
test-mcp-offline: prepare
	test ! -e internal/localloopback/mcp_offline_fixture.go
	test ! -e internal/providerloopsession/mcp_offline_fixture.go
	mcp_fixture_format=$$(gofmt -l internal/localloopback/testdata/mcp_offline_fixture.go.txt internal/providerloopsession/testdata/mcp_offline_fixture.go.txt) && test -z "$$mcp_fixture_format"
	go build -overlay= -tags= ./internal/localloopback ./internal/providerloopsession
	go test -race -count=1 -shuffle=190351 -timeout=5m -tags=sessionless_mcp_offline -overlay=test/mcp-offline-overlay.json -run='^TestLocalSessionCredentialedMCPOfflineWebKnownServiceError' ./internal/ydbstore
	go test -race -count=1 -shuffle=190351 -timeout=5m -tags=sessionless_mcp_offline -overlay=test/mcp-offline-overlay.json -run='^TestLocalSessionCredentialedMCPOfflineWebModelAfterMCPFailure' ./internal/ydbstore
	go test -race -count=1 -shuffle=190351 -timeout=5m -tags=sessionless_mcp_offline -overlay=test/mcp-offline-overlay.json -run='^TestLocalSessionCredentialedMCPOfflineWebUnknownMCPFailure' ./internal/ydbstore
	go test -race -count=1 -shuffle=190351 -timeout=5m -tags=sessionless_mcp_offline -overlay=test/mcp-offline-overlay.json -run='^TestLocalSessionCredentialedMCPOffline' -skip='^TestLocalSessionCredentialedMCPOfflineWeb(KnownServiceError|ModelAfterMCPFailure|UnknownMCPFailure)' ./internal/ydbstore

build: prepare web-stage
	@mkdir -p $(BIN_DIR)
	@set -e; for component in $(COMPONENTS); do \
		printf 'building %s\n' "$$component"; \
		CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
			-o "$(BIN_DIR)/$$component" "./cmd/$$component"; \
	done

dockerless-build: prepare
	@mkdir -p $(BIN_DIR)
	@set -e; for component in control-api reconciler telegram-sender telegram-fake worker-runtime; do \
		printf 'building %s\n' "$$component"; \
		CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
			-o "$(BIN_DIR)/$$component" "./cmd/$$component"; \
	done

.PHONY: dockerless-web-build dockerless-web-up dockerless-web-down
dockerless-web-build: prepare web-stage
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o "$(BIN_DIR)/web-bff" ./cmd/web-bff

attached-worker-build: prepare
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o "$(BIN_DIR)/attached-worker" ./cmd/attached-worker

# Explicit owner-local tool, not a deployed service or a stand startup effect.
.PHONY: local-profile-install-build
local-profile-install-build: prepare
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o "$(BIN_DIR)/local-profile-install" ./cmd/local-profile-install

.PHONY: local-profile-validate-build
local-profile-validate-build: prepare
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o "$(BIN_DIR)/local-profile-validate" ./cmd/local-profile-validate

.PHONY: local-profile-prepare-build
local-profile-prepare-build: prepare
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o "$(BIN_DIR)/local-profile-prepare" ./cmd/local-profile-prepare

attached-worker-package-test: prepare
	go test -race -count=1 ./internal/attachedworkeractivation ./internal/attachedworkerpackage ./internal/attachedworkersession ./cmd/attached-worker
	go test -race -count=20 -shuffle=on ./internal/attachedworkeractivation ./internal/attachedworkerpackage ./internal/attachedworkersession ./cmd/attached-worker

.PHONY: attached-worker-receipt-session-test
attached-worker-receipt-session-test: prepare
	go test -race -count=1 ./internal/attachedworkersealedinput ./internal/attachedworkerreceipt
	go test -race -count=20 -shuffle=on -run '^(TestReceiptSession.*|TestOrdinarySessionSourceStillDeniesReceiptChannel)$$' ./internal/attachedworkersealedinput
	go test -race -count=1 -tags=ydbintegration -run '^TestTestProviderExchangeCloseRevokesBothBearers$$' ./internal/attachedworkersealedinput

.PHONY: attached-worker-prepared-invocation-test
attached-worker-prepared-invocation-test: prepare
	go test -race -count=1 ./internal/attachedworkerdaemon ./internal/codexexec
	go test -race -count=20 -shuffle=on -run '^TestPrepared' ./internal/attachedworkerdaemon ./internal/codexexec

attached-worker-crash-integration: attached-worker-build
	SESSIONLESS_ATTACHED_WORKER_BINARY="$(CURDIR)/$(BIN_DIR)/attached-worker" \
		go test -race -count=3 -shuffle=on -run '^TestActivatedServeCrashRestartCheckpoint$$' ./cmd/attached-worker

attached-worker-active-crash-integration: prepare
	SESSIONLESS_ATTACHED_WORKER_ACTIVE_CRASH_INTEGRATION=1 \
		go test -race -count=3 -shuffle=on -run '^TestActivatedServeActiveCrashFencesRestart$$' ./cmd/attached-worker

attached-worker-security-gate: attached-worker-crash-integration attached-worker-active-crash-integration
	go test -race -count=3 -shuffle=on \
		-run '^(TestAW07TwoOwnersCannotExchangeOrStealConnectionAuthority|TestAW07ClonedOwnerReconnectCannotCrossActivate|TestAW07PostExchangeNetworkLossFencesReplayWithoutStoppingPeer|TestAW07ForeignOwnerCannotReadSameTenantJobOrArtifact|TestAW07TerminalCommitRequiresCurrentOwnerHead|TestHeartbeatAuthorizationRereadsOneConcurrentConnectionAdvance|TestHeartbeatAuthorizationRetainsConcurrentPendingCancel|TestEnrollmentScopeReplayExpiryAudienceAndProof|TestRenameRotateConnectionAndRevokeFences|TestReconnectCancelFencedDiscardsCrossedWorkerSuccess|TestRevokeAndFencedCancelPreventLateCommit|TestBoundMaterializerRejectsSwappedOrTamperedInput|TestBoundMaterializerRejectsResealedForeignHarnessBinding|TestAdapterActiveCancellationRejectsSubstitutionBeforeLocalEffect|TestAdapterStopWaitsForInFlightActiveHeartbeat|TestActiveControlRunnerSettlesInFlightHeartbeatBeforeTerminal|TestActiveControlRunnerFencesUnsettledHeartbeatAtCleanupDeadline|TestSyntheticPinnedReconnectFencesPersistedNonIdleHeads|TestActivatedRunAcceptsSyntheticAttemptAndDeniesInput|TestActivatedServeReconnectsAfterIdleStop|TestActivatedServeAcknowledgesRemoteCancelDuringActiveAttempt)$$' \
		./internal/attachedworker ./internal/attachedworkerhttp ./internal/attachedworkerprotocol ./internal/attachedworkertransport \
		./internal/attachedworkerdaemontransport ./internal/attachedworkersealedinput ./internal/ydbstore ./cmd/attached-worker

attached-worker-security-ydb-gate: prepare
	go test -race -count=1 -tags=ydbintegration \
		-run '^(TestTestProviderExchangeCloseRevokesBothBearers|TestAW07ReceiptTwoOwnerCanonicalTerminalAndReplay|TestAW07AmbiguousReceiptCopyKeepsDeletionFailClosed|TestSessionLifecycleHoldWriteFenceInventoryAndCompletion|TestAW07TwoOwnerClaimAndRevocationKeepSealedInputIsolated|TestAW07RevocationFencesPendingTerminalBeforeRunFinalization|TestAW07TwoOwnerReconnectKeepsPeerClaimAndFencesOldBearer|TestAW07TwoOwnerYDBTLSLostResponseKeepsPeerAndFencesRevokedOwner|TestAW07TwoOwnerYDBSealedArtifactRevocationKeepsPeerReadable|TestAW07TwoOwnerYDBSealedArtifactProcessRevocation|TestAW07TwoActivatedDaemonYDBJoin|TestAW07TwoActivatedProviderDaemonReceipts)$$' ./internal/attachedworkersealedinput ./test/ydbintegration

.PHONY: attached-worker-admin attached-worker-setup

attached-worker-admin: prepare
	go run ./cmd/attached-worker-admin $(ARGS)

attached-worker-setup: prepare
	go run ./cmd/attached-worker $(ARGS)

attached-worker-joined-provider-ydb-gate: prepare
	go test -race -count=$${AW07_PROVIDER_TEST_COUNT:-1} -shuffle=$${AW07_PROVIDER_TEST_SHUFFLE:-off} -timeout=$${AW07_PROVIDER_TEST_TIMEOUT:-240s} -tags=ydbintegration \
		-run '^(TestTestProviderExchangeCloseRevokesBothBearers|TestAW07TwoActivatedProviderDaemonReceipts|TestWebAttachedJoinedProviderDaemonReceipts|TestWebAttachedProductIngressUsesCanonicalScheduler|TestWebAttachedProductIngressRevocationBeforeAdmissionRollsBackOffer|TestAttachedWorkerOnboardingFreshOwnerNativeHandoffAndResourceProjection|TestAttachedWorkerOnboardingOwnerMembershipAndResourceConflicts|TestAttachedWorkerOnboardingSignedRotationReplayAndRevocation)$$' ./internal/attachedworkersealedinput ./test/ydbintegration

attached-worker-native-integration: attached-worker-build
	SESSIONLESS_NATIVE_INTEGRATION=1 SESSIONLESS_ATTACHED_WORKER_BINARY="$(CURDIR)/$(BIN_DIR)/attached-worker" \
		go test -race -count=1 -run '^TestNativePlatformIntegration$$' ./internal/attachedworkerpackage

attached-worker-rootless-integration: attached-worker-build
	SESSIONLESS_ROOTLESS_INTEGRATION=1 SESSIONLESS_ATTACHED_WORKER_BINARY="$(CURDIR)/$(BIN_DIR)/attached-worker" \
		go test -race -count=1 -run '^TestNativePlatformIntegration$$' ./internal/attachedworkerpackage
	SESSIONLESS_ROOTLESS_ACTIVATION_INTEGRATION=1 SESSIONLESS_ATTACHED_WORKER_BINARY="$(CURDIR)/$(BIN_DIR)/attached-worker" \
		go test -race -count=1 -timeout=22m -run '^TestActivatedRootlessServiceAcceptsSyntheticAttempt$$' ./cmd/attached-worker

.PHONY: entity-registry-check entity-registry-test
entity-registry-check:
	@node ./scripts/check-entity-registry.mjs

entity-registry-test:
	@node --test ./scripts/check-entity-registry.test.mjs

docs-check: entity-registry-check entity-registry-test
	@node ./scripts/check-markdown-links.mjs

readme-visual-preview: web-build
	@node ./scripts/readme-visual-preview.mjs

web-install: web-tools
	npm --prefix $(WEB_DIR) ci

web-openapi-check: web-install
	npm --prefix $(WEB_DIR) run api:check

web-check: web-openapi-check
	npm --prefix $(WEB_DIR) run format:check
	npm --prefix $(WEB_DIR) run lint
	npm --prefix $(WEB_DIR) run check
	npm --prefix $(WEB_DIR) run test

web-build: web-install
	npm --prefix $(WEB_DIR) run build

web-stage: web-check web-build
	@test -f "$(WEB_BUILD_DIR)/200.html"
	@mkdir -p "$(WEB_EMBED_DIR)"
	@find "$(WEB_EMBED_DIR)" -mindepth 1 ! -name '.keep' ! -name '.gitignore' -delete
	@cp -R "$(WEB_BUILD_DIR)/." "$(WEB_EMBED_DIR)/"

web-ci: web-stage

web-browser-install: web-install
	npm --prefix $(WEB_DIR) exec playwright -- install $(PLAYWRIGHT_INSTALL_ARGS)

web-browser-test: web-install
	npm --prefix $(WEB_DIR) run test:e2e
	npm --prefix $(WEB_DIR) run test:a11y

.PHONY: web-produced-citations-test
web-produced-citations-test: prepare
	test -x "$(WEB_DIR)/node_modules/.bin/playwright"
	@set -eu; \
	for package in localloopback providerloopsession worker; do \
		path="internal/$$package/search_offline_fixture.go"; \
		test ! -e "$$path" && test ! -L "$$path" || exit 1; \
	done; \
	umask 077; \
	bundle=$$(mktemp -d "$(CURDIR)/.build/citation-browser.XXXXXXXX"); \
	trap 'rm -f "$$bundle/history.json" "$$bundle/refreshed.json" "$$bundle/denied.json"; rmdir "$$bundle"' 0; \
	trap 'exit 1' HUP INT TERM; \
	export SESSIONLESS_CITATION_BROWSER_BUNDLE="$$bundle"; \
	go test -race -count=1 -timeout=5m -tags=sessionless_search_offline -overlay=test/search-offline-overlay.json -run='^TestLocalSessionWebSearchOfflineCitationsTwoSearchOriginalProducer$$' ./internal/ydbstore; \
	cd "$(WEB_DIR)" && node node_modules/@playwright/test/cli.js test --config playwright.produced-citations.config.ts

integration: prepare
	go test -race -tags=integration ./test/integration/...

ydb-integration: prepare
	go test -race -tags=ydbintegration ./test/ydbintegration/...

.PHONY: ready-expiry-retirement-ydb-gate
# Explicit destructive test partition: only four owned old-index tables in
# disposable GitHub CI; this does not start a DB or grant rollout authority.
ready-expiry-retirement-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_READY_EXPIRY_RETIREMENT_CI=1 go test -race -count=1 -timeout=5m -v -tags=ydbintegration \
		-run '^TestReadyExpiryRetirementYDBExistingAndMissing$$' ./test/ydbintegration

.PHONY: run-explanation-ydb-gate
RUN_EXPLANATION_YDB_COUNT ?= 3
# Suite allowance covers additive native fixtures; each resource still has its
# own three-second context and twenty-statement aggregate ceiling.
run-explanation-ydb-gate: prepare
	SESSIONLESS_RUN_EXPLANATION_YDB_GATE=1 go test -race -count=$(RUN_EXPLANATION_YDB_COUNT) -shuffle=on -timeout=10m -tags=ydbintegration \
		-run '^TestRunExplanationYDB' ./test/ydbintegration

.PHONY: retained-compaction-ydb-gate
# Existing disposable CI database only; no local DB startup or profile activation.
retained-compaction-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_OWNED_CURRENT_YDB_GATE=1 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=1 \
		go test -race -count=3 -shuffle=on -timeout=5m \
		-run '^TestLocalRetainedCompactionYDB' ./internal/ydbstore

.PHONY: admission-cost-ydb-gate
.PHONY: attached-inline-output-ydb-gate
# Existing disposable CI database only; native claim/copy custody, fake blobs.
attached-inline-output-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_OWNED_CURRENT_YDB_GATE=1 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=1 \
		go test -race -count=3 -shuffle=on -timeout=5m \
		-run '^TestAttachedInlineOutputYDB' ./internal/ydbstore

.PHONY: attached-resource-generation-ydb-gate
# Existing disposable CI database only; real generation SQL/CAS, no provider.
attached-resource-generation-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_OWNED_CURRENT_YDB_GATE=1 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=1 \
		go test -race -count=3 -shuffle=on -timeout=5m \
		-run '^TestAttachedResourceGenerationYDB' ./internal/ydbstore
	SESSIONLESS_OWNED_CURRENT_YDB_GATE=1 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=1 \
		go test -v -race -count=3 -shuffle=on -timeout=5m -tags=ydbintegration \
		-run '^TestAttachedResourceGenerationYDBJoined' ./internal/attachedworkerstack

admission-cost-ydb-gate: prepare
	SESSIONLESS_RUN_EXPLANATION_YDB_GATE=1 go test -race -count=3 -shuffle=on -timeout=5m -tags=ydbintegration \
		-run '^(TestAdmissionCostV2YDB|TestAdmissionCostV2ServingGate)' ./test/ydbintegration

.PHONY: owned-current-ydb-gate
# Explicit disposable loopback DB required; never publication/activation proof.
owned-current-ydb-gate: prepare
	SESSIONLESS_OWNED_CURRENT_YDB_GATE=1 go test -race -count=3 -shuffle=on -timeout=5m \
		-run '^TestOwnedCurrentYDB' ./internal/ydbstore

.PHONY: local-runtime-ydb-gate
# Existing disposable CI database only; synthetic model, never a live profile.
local-runtime-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_LOCAL_RUNTIME_YDB_GATE=1 SESSIONLESS_LOCAL_RUNTIME_YDB_DISPOSABLE=1 \
		go test -v -race -count=3 -shuffle=on -timeout=5m -tags=ydbintegration \
		-run '^TestLocalRuntimeYDB' ./test/ydbintegration

.PHONY: web-auth-ydb-gate
web-auth-ydb-gate: prepare
	go test -race -count=3 -shuffle=on -timeout=5m -tags=ydbintegration \
		-run '^(TestYandexLoginYDBFreshIdentityMembershipIsolationReplayAndRevocation|TestYandexLoginYDBClientAndProviderBindingDenials|TestYandexBootstrapYDBAtomicFirstIdentityAndNoLink)$$' ./test/ydbintegration

.PHONY: web-identity-v2-ydb-gate
# V2 row and joined HTTP/SQL fixtures; no real provider/deployment activation.
web-identity-v2-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_WEB_IDENTITY_V2_YDB_GATE=1 SESSIONLESS_WEB_IDENTITY_V2_YDB_DISPOSABLE=1 \
		go test -race -count=3 -shuffle=on -timeout=5m \
		-run '^TestWebIdentityV2YDB' ./internal/ydbstore

.PHONY: web-consent-identity-v2-ydb-gate
# Actual consent/operation joins in the existing disposable CI database only.
web-consent-identity-v2-ydb-gate: prepare
	@test "$(GITHUB_ACTIONS)" = true || { echo 'requires disposable GitHub CI'; exit 1; }
	SESSIONLESS_OWNED_CURRENT_YDB_GATE=1 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=1 go test -v -race -count=3 -shuffle=on -timeout=5m -tags=ydbintegration -run '^TestWebSearchConsentIdentityV2YDB' ./internal/ydbstore

local-integration: prepare
	YDB_CONNECTION_STRING="$${YDB_CONNECTION_STRING:-grpc://127.0.0.1:2136/local?go_query_mode=scripting&go_fake_tx=scripting&go_query_bind=declare,numeric}" \
	YDB_ANONYMOUS_CREDENTIALS="$${YDB_ANONYMOUS_CREDENTIALS:-1}" \
	go test -race -tags=localintegration ./test/localintegration/...

e2e-local: prepare
	@./scripts/e2e-local.sh

e2e-local-dockerless: prepare
	@SESSIONLESS_LOCAL_ORCHESTRATOR=dockerless ./scripts/e2e-local.sh

serverless-egress-conformance: prepare
	go vet ./internal/serverlessharness ./internal/serverlessegress ./internal/yandexsubstrate
	go test -race -count=1 -shuffle=on -timeout=2m ./internal/serverlessharness ./internal/serverlessegress ./internal/yandexsubstrate
	go test -race -count=50 -shuffle=on -timeout=2m -run '^TestJoinedEgress' ./internal/serverlessegress

provider-conformance: prepare
	go vet ./internal/domain ./internal/ports ./internal/sessionlessharness ./internal/harnessconformance ./internal/codexexec ./internal/codexopenrouter ./internal/opencodeopenrouter ./internal/directopenrouter ./internal/providercomposition
	go test -race -count=50 -shuffle=on -timeout=5m ./internal/domain ./internal/ports ./internal/sessionlessharness ./internal/harnessconformance ./internal/providercomposition
	go test -race -count=10 -shuffle=on -timeout=2m ./internal/codexexec ./internal/codexopenrouter
	go test -race -count=10 -shuffle=on -timeout=2m ./internal/opencodeopenrouter
	go test -race -count=10 -shuffle=on -timeout=2m ./internal/directopenrouter
	$(MAKE) provider-conformance-fuzz

attached-worker-oci-integration: prepare
	@./scripts/test-attached-worker-oci.sh

attached-worker-oci-linux-rootless-ci: prepare
	@./scripts/test-attached-worker-oci-linux-rootless.sh

provider-conformance-fuzz: prepare
	go test -run='^$$' -fuzz=FuzzCodexJSONLParserNeverCommitsMalformedTerminal -fuzztime=2s ./internal/codexexec
	go test -run='^$$' -fuzz=FuzzOpenCodeJSONLParserNeverCommitsMalformedTerminal -fuzztime=2s ./internal/opencodeopenrouter
	go test -run='^$$' -fuzz=FuzzResponseParserNeverCommitsMalformedTerminal -fuzztime=2s ./internal/directopenrouter

# Keep local and release verification complete. GitHub CI runs the unchanged
# offline worker and egress gates in its existing isolated security job instead.
.PHONY: ci-core ci-core-base ci-partition-test
ci: ci-core test-connected attached-worker-security-gate serverless-egress-conformance

CI_CORE_CHECKS := docs-check cloud-web-smoke-test observability-config-check web-ci generate test-ordinary build integration image-publication-test image-build-inputs-test image-publish-policy-test registry-gc-policy-test release-policy-test local-stand-policy-test dockerless-stand-policy-test go-cache-policy-test ci-partition-test
ci-core: $(CI_CORE_CHECKS)
ci-core-base: $(subst test-ordinary,test-ordinary-ci-base,$(CI_CORE_CHECKS))

# Offline development tool, deliberately excluded from deployed COMPONENTS.
# Real bindings/ownership receipts are operator-private inputs, never CI defaults.
OBSERVABILITY_CONFIG_ROOT ?= observability
OBSERVABILITY_PROFILE ?= cloud-dev
OBSERVABILITY_OUTPUT ?= $(CURDIR)/.build/observability-preview
OBSERVABILITY_SCHEMA_OUTPUT ?= $(CURDIR)/.build/observability-schema
OBSERVABILITY_CANARY_INPUT ?= observability/canary.yaml
OBSERVABILITY_CANARY_OUTPUT ?= $(CURDIR)/.build/observability-canary-plan
OBSERVABILITY_CANARY_SCHEMA_OUTPUT ?= $(CURDIR)/.build/observability-canary-schema
.PHONY: observability-config-check observability-config-render observability-config-schema observability-config-test observability-config-fuzz observability-canary-render observability-canary-schema
observability-config-check: prepare
	go run ./cmd/observability-config validate --root "$(OBSERVABILITY_CONFIG_ROOT)" --profile "$(OBSERVABILITY_PROFILE)"
	go run ./cmd/observability-config canary-validate --input "$(OBSERVABILITY_CANARY_INPUT)"

observability-config-render: prepare
	go run ./cmd/observability-config render --root "$(OBSERVABILITY_CONFIG_ROOT)" --profile "$(OBSERVABILITY_PROFILE)" --out "$(OBSERVABILITY_OUTPUT)"

observability-config-schema: prepare
	go run ./cmd/observability-config schema --out "$(OBSERVABILITY_SCHEMA_OUTPUT)"

observability-canary-render: prepare
	go run ./cmd/observability-config canary-render --input "$(OBSERVABILITY_CANARY_INPUT)" --out "$(OBSERVABILITY_CANARY_OUTPUT)"

observability-canary-schema: prepare
	go run ./cmd/observability-config canary-schema --out "$(OBSERVABILITY_CANARY_SCHEMA_OUTPUT)"

observability-config-test: prepare
	go vet ./internal/observabilityconfig ./cmd/observability-config
	go test -race -count=1 -timeout=2m ./internal/observabilityconfig ./cmd/observability-config
	go test -race -count=20 -shuffle=on -timeout=3m ./internal/observabilityconfig ./cmd/observability-config

observability-config-fuzz: prepare
	go test -run='^$$' -fuzz=FuzzDecodeYAML -fuzztime=2s -parallel=1 ./internal/observabilityconfig
	go test -run='^$$' -fuzz=FuzzCanaryDecode -fuzztime=2s -parallel=1 ./internal/observabilityconfig

OPS_SIGNAL_PACKAGES := ./internal/opssignal ./internal/portlog ./internal/outboxwake ./internal/serverlesshttp ./internal/scheduler ./internal/sessioningress ./internal/sessionapi ./internal/webapi ./internal/webbff ./internal/yandexoauth ./internal/telegramoidc ./internal/sqsqueue ./internal/yandextriggers ./internal/worker ./internal/attachedworkertransport ./internal/attachedworkerreceipt ./internal/controlapi ./cmd/control-api ./cmd/worker-runtime
.PHONY: ops-signal-test ops-signal-unit-test
ops-signal-test: ops-signal-unit-test
	go test -race -count=1 -timeout=3m -run='^TestLocalSessionManagerCompletionConnected$$' ./internal/ydbstore
	go test -race -count=2 -shuffle=on -timeout=3m -run='^TestLocalSessionManagerCompletionConnected$$' ./internal/ydbstore

ops-signal-unit-test: prepare
	go vet $(OPS_SIGNAL_PACKAGES)
	go test -race -count=1 -timeout=3m $(OPS_SIGNAL_PACKAGES)
	go test -race -count=20 -shuffle=on -timeout=3m -run='^TestOps' $(OPS_SIGNAL_PACKAGES)

ci-partition-test:
	node --test scripts/test-ci-partition.mjs
	node --test scripts/test-ci-ydb-readiness.mjs

image-publication-test:
	@./scripts/test-image-publication.sh

image-build-inputs-test:
	@./scripts/test-image-build-inputs.sh

image-publish-policy-test:
	@./scripts/test-image-publish-policy.sh

registry-gc-policy-test:
	@./scripts/test-registry-gc-policy.sh

release-policy-test:
	@./scripts/test-release-policy.sh
	@./scripts/test-stage-release-assets.sh

local-stand-policy-test:
	@./scripts/test-local-stand-policy.sh

dockerless-stand-policy-test:
	@./scripts/test-dockerless-stand-policy.sh

image-reproducibility-test:
	@./scripts/test-image-reproducibility.sh

budget-policy-test:
	@./scripts/test-cloud-budget-policy.sh

web-secret-load-test:
	@./scripts/test-cloud-web-secret-load.sh

web-deployment-policy-test:
	@./scripts/test-web-deployment-policy.sh
	@node --test scripts/test-web-deployment-plan-policy.mjs

cloud-web-smoke-test:
	@node --test scripts/test-cloud-web-smoke.mjs

cloud-web-smoke:
	@./scripts/cloud-web-smoke.sh

terraform-ci:
	$(TERRAFORM) fmt -recursive -check -diff infra/terraform
	$(TERRAFORM) -chdir=infra/terraform/bootstrap init -backend=false -input=false
	$(TERRAFORM) -chdir=infra/terraform/bootstrap validate
	$(TERRAFORM) -chdir=infra/terraform/cloud-dev init -backend=false -input=false
	$(TERRAFORM) -chdir=infra/terraform/cloud-dev validate
	@plan_log=$$(mktemp "$${TMPDIR:-/tmp}/sessionless-web-plan.XXXXXX"); \
	trap 'rm -f "$$plan_log"' EXIT HUP INT TERM; \
	if ! $(TERRAFORM) -chdir=infra/terraform/cloud-dev test -filter=web_deployment.tftest.hcl -filter=native_logging.tftest.hcl -verbose -json >"$$plan_log"; then \
		cat "$$plan_log"; exit 1; \
	fi; \
	./scripts/test-web-deployment-policy.sh --plan-json "$$plan_log" && \
	NATIVE_LOG_TEST_PLAN_JSON="$$plan_log" node --test scripts/test-native-log-destination.mjs
	sh scripts/test-cloud-preflight.sh
	$(MAKE) budget-policy-test
	$(MAKE) web-secret-load-test
	$(MAKE) web-deployment-policy-test
	$(MAKE) registry-gc-policy-test
	$(MAKE) release-policy-test

cloudflare-edge-ci:
	npm --prefix infra/cloudflare/telegram-edge ci
	npm --prefix infra/cloudflare/telegram-edge run check

compose-config:
	docker compose --project-name sessionless-dev config --quiet

images:
	@VERSION="$(VERSION)" COMMIT="$(COMMIT)" BUILT_AT="$(BUILT_AT)" ./scripts/build-runtime-images.sh

dev-up:
	@./scripts/dev-up.sh

dev-seed:
	@./scripts/seed-local.sh

migrate-local: prepare
	@./scripts/migrate-local.sh

migration-status: prepare
	go run ./cmd/schema-migrate status

partition-status: prepare
	go run ./cmd/schema-inspect

partition-backfill: prepare
	go run ./cmd/schema-backfill

.PHONY: identity-maintenance identity-maintenance-test
# Operator-only fixed identity inventory/CAS. No implicit apply or serving install.
identity-maintenance: prepare
	@go run ./cmd/identity-maintenance $(ARGS)

identity-maintenance-test: prepare fmt-check
	env -u YDB_CONNECTION_STRING \
		SESSIONLESS_WEB_IDENTITY_V2_YDB_GATE=0 SESSIONLESS_WEB_IDENTITY_V2_YDB_DISPOSABLE=0 \
		SESSIONLESS_OWNED_CURRENT_YDB_GATE=0 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=0 \
		GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GONOPROXY=none GOVCS='*:off' \
		go test -race -count=1 -shuffle=on -timeout=90s -run '^TestIdentityMaintenance' ./cmd/identity-maintenance ./internal/ydbstore

ready-expiry-repair: prepare
	go run ./cmd/ready-expiry-repair $(ARGS)

ready-expiry-repair-test: prepare fmt-check
	env -u YDB_CONNECTION_STRING \
		SESSIONLESS_OWNED_CURRENT_YDB_GATE=0 SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=0 \
		GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GONOPROXY=none GOVCS='*:off' \
		go test -race -count=1 -shuffle=on -timeout=90s ./cmd/ready-expiry-repair ./internal/ydbstore

cloud-app-reset-plan: prepare
	@./scripts/cloud-app-reset.sh plan

cloud-app-reset: prepare
	@./scripts/cloud-app-reset.sh execute

session-delete-request: prepare
	go run ./cmd/session-delete request

session-delete-plan: prepare
	go run ./cmd/session-delete plan

session-delete: prepare
	go run ./cmd/session-delete execute

session-hold: prepare
	go run ./cmd/session-delete hold

session-release-hold: prepare
	go run ./cmd/session-delete release-hold

worker-once:
	docker compose --project-name sessionless-dev --profile worker run --rm worker-runtime

dockerless-up:
	@./scripts/dockerless-local.sh up

dockerless-status:
	@./scripts/dockerless-local.sh status

dockerless-worker-once:
	@./scripts/dockerless-local.sh worker-once

dockerless-logs:
	@./scripts/dockerless-local.sh logs

dockerless-down:
	@./scripts/dockerless-local.sh down

dockerless-web-up:
	@./scripts/dockerless-local.sh start web-bff

dockerless-web-down:
	@./scripts/dockerless-local.sh stop web-bff

web-bootstrap: prepare
	go run ./cmd/web-bootstrap

dev-down:
	docker compose --project-name sessionless-dev down --remove-orphans

dev-reset:
	@./scripts/dev-reset.sh

# RepoWise is an explicitly optional local development experiment. These
# targets are deliberately leaves: no normal build, test, CI, dev, image, or
# release target depends on them.
repowise-install repowise-index repowise-update repowise-status repowise-doctor repowise-mcp repowise-mcp-smoke repowise-evaluate repowise-stop repowise-uninstall-plan repowise-uninstall:
	@./scripts/repowise-local.sh $(@:repowise-%=%)

repowise-policy-test:
	@./scripts/test-repowise-local-policy.sh

clean:
	rm -rf ".build"
