# Copyright 2023 UMH Systems GmbH
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
include ./Makefile.Common

# In CI, each test target writes a JUnit report named after the target.
# ci.yml collects the reports and posts them as a comment on the pull request.
ifeq ($(CI), true)
JUNIT_REPORT = test-reports/$@.xml
endif

GINKGO_CMD=go run github.com/onsi/ginkgo/v2/ginkgo
GINKGO_FLAGS=-r --output-interceptor-mode=none -trace -p --randomize-all --cover --coverprofile=cover.profile $(if $(JUNIT_REPORT),--junit-report=$(JUNIT_REPORT))
GINKGO_SERIAL_FLAGS=$(GINKGO_FLAGS) --procs=1

GOTESTSUM_FLAGS=--format pkgname $(if $(JUNIT_REPORT),--junitfile $(JUNIT_REPORT)) -- -race -coverprofile=cover.profile

# make build writes the binary to BENTHOS_BIN with BENTHOS_VERSION as its
# version. The Dockerfile and release.yml override both, and set GOOS, GOARCH
# and CGO_ENABLED in the environment, so every shipped binary is built here.
# The image's binary reports an empty version: ENG-8896.
BENTHOS_BIN ?= tmp/bin/benthos
BENTHOS_VERSION ?= temp
LOG_LEVEL ?= INFO
CONFIG ?= ./config/opcua-hex-test.yaml

# The patches in patches/ change the pinned Redpanda Connect module, so a
# plugin of ours can build Connect's own redpanda input
# (connect-redpanda-forward.patch) with an opt-in key_pattern field that drops
# records whose key does not match before a message is built for them
# (connect-key-filter.patch). The key-filter patch also rewrites push() and
# pop() of the ordered franz reader, which Connect's redpanda and
# redpanda_migrator inputs run with the filter off; there it is meant to keep
# upstream's behaviour.
# How the patched copy is built and checked: scripts/patch-connect.sh and
# scripts/verify-patched.sh. Build with GOFLAGS="$(PATCHED_GOFLAGS)".
CONNECT_PKG := github.com/redpanda-data/connect/v4
CONNECT_VENDOR := .connect-patched
CONNECT_COMMIT_VAR := main.connectPatchedCommit
CONNECT_PATCHED_PKGS := $(CONNECT_PKG)/internal/impl/kafka/... \
	$(CONNECT_PKG)/public/components/kafka/redpandaforward
# The modfile path must be absolute: the ginkgo CLI compiles each suite in a
# child process whose working directory is the package, where a relative
# -modfile would not resolve.
PATCHED_GOFLAGS := -modfile=$(CURDIR)/go.patched.mod -tags=connect_patched

.PHONY: all
all: clean build

.PHONY: install
install: install-tools

.PHONY: clean
clean:
	rm -rf tmp/bin tmp/benthos-*.zip .tools/*

# GOWORK=off: a go.work above the checkout would make go reject -modfile and
# resolve the wrong modules for the patched recipes.
.PHONY: run
run: patch-connect
	GOWORK=off GOFLAGS="$(PATCHED_GOFLAGS)" go run cmd/benthos/main.go run --log.level $(LOG_LEVEL) $(CONFIG)

.PHONY: build
build: patch-connect
	@mkdir -p $(dir $(BENTHOS_BIN))
	@commit=$$(git -C $(CONNECT_VENDOR) --git-dir=.git --work-tree=. rev-parse HEAD) && \
	GOWORK=off GOFLAGS="$(PATCHED_GOFLAGS)" go build \
       -ldflags "-s -w \
       -X github.com/redpanda-data/benthos/v4/internal/cli.Version=$(BENTHOS_VERSION) \
       -X github.com/redpanda-data/benthos/v4/internal/cli.DateBuilt=$$(date -u +%Y-%m-%dT%H:%M:%SZ) \
       -X $(CONNECT_COMMIT_VAR)=$$commit" \
       -o $(BENTHOS_BIN) \
       cmd/benthos/main.go
	@CONNECT_COMMIT_VAR=$(CONNECT_COMMIT_VAR) scripts/verify-patched.sh $(BENTHOS_BIN)

.PHONY: verify-patched
verify-patched:
	@CONNECT_COMMIT_VAR=$(CONNECT_COMMIT_VAR) scripts/verify-patched.sh $(BENTHOS_BIN)

.PHONY: patch-connect
patch-connect:
	@scripts/patch-connect.sh

# The tests the patches carry (TestUMHPatch*).
.PHONY: test-connect-patches
test-connect-patches: patch-connect
	@GOWORK=off GOFLAGS="$(PATCHED_GOFLAGS)" go test -count=1 -run '^TestUMHPatch' $(CONNECT_PATCHED_PKGS)

# The patched packages' own unit tests, so a patch that breaks an upstream test
# fails too. The integration tests skip themselves without a broker. Separate
# from test-connect-patches because the kafka package takes minutes.
.PHONY: test-connect-upstream
test-connect-upstream: patch-connect
	@GOWORK=off GOFLAGS="$(PATCHED_GOFLAGS)" go test -count=1 -timeout 15m -skip '^TestUMHPatch' $(CONNECT_PATCHED_PKGS)

.PHONY: test-scripts
test-scripts:
	@.github/scripts/resolve-release.test.sh
	@.github/scripts/bump-umh-core.test.sh
	@scripts/patch-connect.test.sh
	@scripts/verify-patched.test.sh

# unpatch-connect refuses while a patch-connect run is active: removing its
# lock would let a second run prepare the copy while the first still works,
# and the first run's exit trap would remove a later run's lock. A lock whose
# owner has died does not block the cleanup.
.PHONY: unpatch-connect
unpatch-connect:
	@if [ -f .connect-patched.lock/pid ] && kill -0 $$(cat .connect-patched.lock/pid) 2>/dev/null; then \
	  echo "error: a patch-connect run (pid $$(cat .connect-patched.lock/pid)) is active; retry when it finishes" >&2; \
	  exit 1; \
	fi
	@rm -rf go.patched.* .connect-patched .connect-patched.tmp.* .connect-patched.lock && \
	echo "removed go.patched.*, .connect-patched, its lock and temporary directories; the committed go.mod was never touched"

# The reliable-delivery specs need the patched build. They run under -race
# like the other Ginkgo targets: they are the most concurrent specs in the
# package (ack callbacks, commit ticks, rebalance). Like test-faultopcua they
# run in one process: each spec binds its own broker ports, and concurrent
# processes can be handed the same one. GINKGO_SERIAL_FLAGS also writes
# their JUnit report for the PR test reporter.
.PHONY: test-uns-patched
test-uns-patched: patch-connect
	@GOWORK=off GOFLAGS="$(PATCHED_GOFLAGS)" $(GINKGO_CMD) $(GINKGO_SERIAL_FLAGS) --race --label-filter='reliable_delivery' ./uns_plugin/...

.PHONY: lint
lint: $(LINT)
	$(LINT) run

.PHONY: lint-fix
lint-fix: $(LINT)
	$(LINT) run --fix

.PHONY: fmt
fmt: $(GOFUMPT) $(GCI)
	$(GOFUMPT) -w .
	$(GCI) write --skip-generated -s standard -s default -s 'prefix(github.com/united-manufacturing-hub/benthos-umh)' .

.PHONY: license-fix
license-fix:
	@$(LICENSE_EYE) header fix

.PHONY: license-check
license-check:
	@$(LICENSE_EYE) header check

# -e: uns_plugin imports the patched-only redpandaforward package under the connect_patched build tag, which tidy cannot resolve from the committed go.mod.
.PHONY: setup-test-deps
setup-test-deps:
	@go get -t ./...
	@go mod tidy -e

.PHONY: update-benthos
update-benthos:
	@go get github.com/redpanda-data/connect/public/bundle/free/v4@latest && \
  go get github.com/redpanda-data/connect/v4@latest && \
  go get github.com/redpanda-data/benthos/v4@latest && \
  go mod tidy -e

.PHONY: test
test: setup-test-deps
	@# reliable-delivery specs need the patched build; test-uns-patched runs them.
	@$(GINKGO_CMD) $(GINKGO_FLAGS) --label-filter='!reliable_delivery' ./...

.PHONY: test-schema-export
test-schema-export: $(GOTESTSUM)
	@$(GOTESTSUM) $(GOTESTSUM_FLAGS) ./cmd/schema-export/... ./cmd/tools/generate_plugins/...

# faulteip's tests use plain testing, which Ginkgo cannot report, so
# gotestsum runs them and writes their JUnit report; every other eip package,
# unconnected included, is a Ginkgo suite.
.PHONY: test-eip
test-eip: $(GOTESTSUM)
	@$(GINKGO_CMD) $(GINKGO_FLAGS) --race --skip-package=faulteip ./eip_plugin/...
	@$(GOTESTSUM) --format pkgname $(if $(JUNIT_REPORT),--junitfile test-reports/$@-faulteip.xml) -- -race ./eip_plugin/internal/faulteip/...

.PHONY: test-modbus
test-modbus:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./modbus_plugin/...

.PHONY: test-noderedjs
test-noderedjs:
	@TEST_NODERED_JS=true \
		$(GINKGO_CMD) $(GINKGO_FLAGS) ./nodered_js_plugin/...

# The handshake engine hands a machine to a script, so its tests run under -race.
.PHONY: test-handshake
test-handshake: $(GOTESTSUM)
	@$(GOTESTSUM) $(GOTESTSUM_FLAGS) ./handshake/

.PHONY: test-unit-opc
test-unit-opc:
	@TEST_OPCUA_UNIT=true \
		$(GINKGO_CMD) $(GINKGO_FLAGS) --skip-package=faultopcua ./opcua_plugin/...

# The fault server's tests rely on the race detector to catch the gopcua
# defects the package works around, so CI runs them here, with --race. They run
# in one process: each server takes a free port from the operating system and
# binds it a moment later, and two processes doing that at once can be handed
# the same one.
.PHONY: test-faultopcua
test-faultopcua:
	@$(GINKGO_CMD) $(GINKGO_SERIAL_FLAGS) --race ./opcua_plugin/internal/faultopcua/...

.PHONY: test-integration-opc
test-integration-opc:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./opcua_plugin/...

# reliable-delivery specs need the patched build; test-uns-patched runs them.
.PHONY: test-uns
test-uns:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) --label-filter='!redpanda && !reliable_delivery' ./uns_plugin/...

.PHONY: test-uns-redpanda
test-uns-redpanda:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) --label-filter='!reliable_delivery' ./uns_plugin/...

.PHONY: test-historian
test-historian:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) --label-filter='!postgres' ./historian_plugin/...

# Functional TimescaleDB integration tests (testcontainers). Excludes the 'load' throughput
# test, which is too heavy for CI -- run it on demand with test-historian-load.
.PHONY: test-historian-postgres
test-historian-postgres:
	@TEST_HISTORIAN=true $(GINKGO_CMD) $(GINKGO_FLAGS) --label-filter='postgres && !load' ./historian_plugin/...

# Heavy throughput test only; run locally when validating write performance, not in CI.
.PHONY: test-historian-load
test-historian-load:
	@TEST_HISTORIAN=true $(GINKGO_CMD) $(GINKGO_FLAGS) --label-filter='load' ./historian_plugin/...

.PHONY: test-s7comm
test-s7comm:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./s7comm_plugin/...

.PHONY: test-sensorconnect
test-sensorconnect:
	@$(GINKGO_CMD) $(GINKGO_SERIAL_FLAGS) ./sensorconnect_plugin/...

.PHONY: test-stream-processor
test-stream-processor:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) --race ./stream_processor_plugin/...

.PHONY: fuzz-stream-processor
fuzz-stream-processor:
	@echo "Running fuzz tests for stream processor (press Ctrl+C to stop)..."
	@cd stream_processor_plugin && go test -tags=fuzz -fuzz=FuzzStreamProcessor

.PHONY: test-tag-processor
test-tag-processor:
	@TEST_TAG_PROCESSOR=true \
		$(GINKGO_CMD) $(GINKGO_FLAGS) ./tag_processor_plugin/...

.PHONY: test-snowflake-put
test-snowflake-put: $(GOTESTSUM)
	@$(GOTESTSUM) $(GOTESTSUM_FLAGS) ./snowflake_put_plugin/...

.PHONY: test-sparkplug
test-sparkplug:
	$(GINKGO_CMD) $(GINKGO_FLAGS) ./sparkplug_plugin/...

# Runs the Sparkplug B specification tests (sparkplug_plugin/specification_*_test.go) against a Mosquitto broker
# in Docker. The tests drop and hold connections, so they run on one process.
SPARKPLUG_SPEC_CONTAINER ?= sparkplug-specification-mosquitto
SPARKPLUG_SPEC_PORT ?= 18830
# The tests parse Mosquitto's log text, so the image is pinned by version and digest.
SPARKPLUG_SPEC_IMAGE ?= eclipse-mosquitto:2.1.4-alpine@sha256:fa12172a051310efe5bcb7a6a11b77bd5faacb82cbacd7742aa758bf024fd8e4

.PHONY: test-sparkplug-specification
test-sparkplug-specification:
	@docker rm -f $(SPARKPLUG_SPEC_CONTAINER) >/dev/null 2>&1 || true
	docker run -d --name $(SPARKPLUG_SPEC_CONTAINER) -p 127.0.0.1:$(SPARKPLUG_SPEC_PORT):1883 \
		-v $(CURDIR)/sparkplug_plugin/testdata/mosquitto-specification.conf:/mosquitto/config/mosquitto.conf:ro \
		$(SPARKPLUG_SPEC_IMAGE)
	@for attempt in $$(seq 1 50); do \
		docker logs $(SPARKPLUG_SPEC_CONTAINER) 2>&1 | grep -q ' running$$' && exit 0; \
		sleep 0.2; \
	done; \
	echo "could not set the test up: Mosquitto did not report that it is running within 10 s"; \
	docker logs $(SPARKPLUG_SPEC_CONTAINER); \
	docker rm -f $(SPARKPLUG_SPEC_CONTAINER) >/dev/null; \
	exit 1
	@TZ=Asia/Kolkata SPARKPLUG_SPEC_BROKER=127.0.0.1:$(SPARKPLUG_SPEC_PORT) SPARKPLUG_SPEC_CONTAINER=$(SPARKPLUG_SPEC_CONTAINER) \
		$(GINKGO_CMD) --tags=specification --label-filter=specification --procs=1 --fail-on-empty -v \
		$(if $(JUNIT_REPORT),--junit-report=$(JUNIT_REPORT)) ./sparkplug_plugin; \
		status=$$?; docker rm -f $(SPARKPLUG_SPEC_CONTAINER) >/dev/null; exit $$status

.PHONY: test-classic-to-core
test-classic-to-core:
	@TEST_CLASSIC_TO_CORE=1 \
		$(GINKGO_CMD) $(GINKGO_FLAGS) ./classic_to_core_plugin/...

# The hardware specs skip themselves unless TEST_ADS_TC2_/TC3_TARGET_IP name a
# reachable PLC, so this runs the unit specs alone by default.
.PHONY: test-ads
test-ads:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./beckhoff_ads_plugin/...

.PHONY: test-bundle
test-bundle:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./cmd/benthos/bundle/...

# third_party/tiktoken-go is its own module, so ./... from the root skips its
# tests. The check after them fails if github.com/dlclark/regexp2 v1
# (CVE-2026-77299) is linked into the binary again, for example because the
# replace in go.mod stopped applying. The vocabulary files are embedded, so the
# tests need no network access.
.PHONY: test-tiktoken
test-tiktoken: $(GOTESTSUM)
	@cd third_party/tiktoken-go && $(GOTESTSUM) --format pkgname $(if $(JUNIT_REPORT),--junitfile $(CURDIR)/$(JUNIT_REPORT)) -- -race ./...
	@deps=$$(go list -deps ./cmd/benthos) || exit 1; \
	if printf '%s\n' "$$deps" | grep -qx 'github.com/dlclark/regexp2'; then \
		echo 'github.com/dlclark/regexp2 v1 is linked into cmd/benthos again (CVE-2026-77299); see third_party/tiktoken-go/README.md'; \
		exit 1; \
	fi

.PHONY: test-pkg
test-pkg:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./pkg/...

.PHONY: test-downsampler
test-downsampler:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./downsampler_plugin/...

.PHONY: test-pkg-umh-topic
test-pkg-umh-topic:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./pkg/umh/topic/...

.PHONY: test-pkg-compatibility
test-pkg-compatibility:
	@$(GINKGO_CMD) $(GINKGO_FLAGS) ./pkg/compatibility/...

.PHONY: bench-pkg-umh-topic
bench-pkg-umh-topic:
	go test -bench=. -benchmem ./pkg/umh/topic/...

.PHONY: bench-stream-processor
bench-stream-processor:
	go test -bench=. -benchmem -benchtime=10s ./stream_processor_plugin/...

.PHONY: test-topic-browser
test-topic-browser:
	@TEST_TOPIC_BROWSER=1 \
		$(GINKGO_CMD) $(GINKGO_FLAGS) ./topic_browser_plugin/...

# Generate Go files from protobuf for topic browser
.PHONY: proto
proto:
	rm pkg/umh/topic/proto/topic_browser_data.pb.go 2>/dev/null || true
	$(PROTOC) \
		-I=pkg/umh/topic/proto \
		--go_out=pkg/umh/topic/proto \
		pkg/umh/topic/proto/topic_browser_data.proto
	@echo "Successfully generated topic_browser_data.pb.go"

# Generate UMH plugin list and schema files for ManagementConsole
.PHONY: generate-schema
generate-schema:
ifndef VERSION
	$(error VERSION is required. Usage: make generate-schema VERSION=0.11.7)
endif
	go run ./cmd/tools/generate_plugins .
	go build -o ./tmp/schema-export ./cmd/schema-export
	./tmp/schema-export -version $(VERSION) -format benthos
	./tmp/schema-export -version $(VERSION) -format json-schema
	./tmp/schema-export -version $(VERSION) -format mapping

.PHONY: changelog
changelog: $(CHANGIE)
	$(CHANGIE) new

# Batches the fragments into .changelog/<version>.md, moves them to .changelog/<version>/ and regenerates CHANGELOG.md.
# prepare-release.yml runs it for the release PR; the release workflow copies .changelog/<version>/ into umh-core.
# Fails if that version file already exists.
.PHONY: release-changelog
release-changelog: $(CHANGIE)
ifndef VERSION
	$(error VERSION is required. Usage: make release-changelog VERSION=v0.17.0)
endif
	$(CHANGIE) batch $(VERSION) --move-dir $(VERSION)
	$(CHANGIE) merge

.PHONY: serve-pprof
serve-pprof:
	@export PATH="$(TOOLS_BIN_DIR)/graphviz:$$PATH" && \
		if ! which dot > /dev/null; then \
			echo "error: dot not installed (run make install)" >&2; \
			exit 1; \
		fi && \
		go tool pprof -http=:8080 "localhost:4195/debug/pprof/profile?seconds=20"
