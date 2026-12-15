// Copyright 2026 UMH Systems GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package beckhoff_ads_plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	adsLib "github.com/RuneRoven/go-ads/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

// udpTimeout is what an unanswered identify or route-registration exchange on
// UDP 48899 fails with.
var udpTimeout = &net.OpError{Op: "read", Net: "udp4", Err: os.ErrDeadlineExceeded}

// udpRefused is what an identify or route-registration exchange fails with
// when the host answers with ICMP port unreachable.
var udpRefused = &net.OpError{Op: "read", Net: "udp4", Err: &os.SyscallError{Syscall: "recvfrom", Err: syscall.ECONNREFUSED}}

// The errors go-ads v2.4.0 returns for a route it could not get served. Each
// is built as go-ads builds it.
var (
	// conn_route.go:72: the PLC refused the UDP registration.
	errRouteRefused = fmt.Errorf("connect: %w", &adsLib.Error{
		Code: adsLib.CodeRouteRegisterFailed, Op: "AddRemoteRoute",
		Err: errors.New("route registration failed with error code: 1796"),
	})
	// session.go:1046: the route was registered but never served; the last
	// probe saw a closed transport.
	errRouteNeverServed = &adsLib.Error{
		Code: adsLib.CodeRouteActivationFailed,
		Err:  fmt.Errorf("route %q, 10s: %w", "benthosADS-1.2.3.4", &adsLib.Error{Code: adsLib.CodeTCPClosed}),
	}
	// conn_route.go:62: newError wraps whatever the exchange failed with, here
	// a router that answered nothing.
	errRouteDeafRouter = &adsLib.Error{
		Code: adsLib.CodeRouteRegisterFailed, Op: "AddRemoteRoute",
		Err: &adsLib.Error{Code: adsLib.CodeRouterUnresponsive},
	}
	// conn_route.go:62: no device answered the UDP registration.
	errRouteUnanswered = &adsLib.Error{Code: adsLib.CodeRouteRegisterFailed, Op: "AddRemoteRoute", Err: udpTimeout}
)

// goADSRecord sends one record through the go-ads log bridge, as go-ads would.
func goADSRecord(level slog.Level, msg string, args ...any) capturedLog {
	log, recs := capturingLogger()
	classified(log).Slog().Log(context.Background(), level, msg, args...)
	Expect(*recs).To(HaveLen(1))
	return (*recs)[0]
}

// haveKind checks that a line carries the error_kind and error_owner of kind.
func haveKind(kind *errclass.Kind) OmegaMatcher {
	return HaveField("Attrs", SatisfyAll(
		HaveKeyWithValue("error_kind", kind.String()),
		HaveKeyWithValue("error_owner", string(kind.Owner())),
	))
}

var _ = Describe("classifier", func() {
	It("classifies no error as ads::unclassified", func() {
		Expect(kindUnclassified.String()).To(Equal("ads::unclassified"))
	})

	// umh-core groups and routes the lines of this input by these names and
	// owners, so a renamed Kind or a flipped owner fails here.
	DescribeTable("pins every Kind and its owner",
		func(kind *errclass.Kind, name, owner string) {
			Expect(kind.String()).To(Equal("ads::" + name))
			Expect(kind.Owner()).To(BeEquivalentTo(owner))
		},
		Entry(nil, kindConnectionDropped, "connection_dropped", "user"),
		Entry(nil, kindSessionDisconnected, "session_disconnected", "user"),
		Entry(nil, kindHeartbeatResubscribe, "heartbeat_resubscribe", "user"),
		Entry(nil, kindResubscribeFailed, "resubscribe_failed", "user"),
		Entry(nil, kindHeartbeatObserveOnly, "heartbeat_observe_only", "user"),
		Entry(nil, kindTargetUnreachable, "target_unreachable", "user"),
		Entry(nil, kindTargetPortNotFound, "target_port_not_found", "user"),
		Entry(nil, kindReconnectFailing, "reconnect_failing", "user"),
		Entry(nil, kindRouteFault, "route_fault", "user"),
		Entry(nil, kindPLCNotRunning, "plc_not_running", "user"),
		Entry(nil, kindPLCOverloaded, "plc_overloaded", "user"),
		Entry(nil, kindPLCCapabilityMissing, "plc_capability_missing", "user"),
		Entry(nil, kindSymbolConfig, "symbol_config", "user"),
		Entry(nil, kindInvalidHostAMS, "invalid_host_ams", "user"),
		Entry(nil, kindInvalidTargetAMS, "invalid_target_ams", "user"),
		Entry(nil, kindInvalidConfig, "invalid_config", "user"),
		Entry(nil, kindSessionCreateFailed, "session_create_failed", "umh"),
		Entry(nil, kindSymbolCacheMiss, "symbol_cache_miss", "umh"),
		Entry(nil, kindNoInitialSamples, "no_initial_samples", "umh"),
		Entry(nil, kindReadGap, "read_gap", "umh"),
		Entry(nil, kindBatchReadFallback, "batch_read_fallback", "user"),
		Entry(nil, kindReadTimeout, "read_timeout", "user"),
		Entry(nil, kindCloseFailed, "close_failed", "user"),
		Entry(nil, kindProtocolDecode, "protocol_decode", "umh"),
		Entry(nil, kindInternalBug, "internal_bug", "umh"),
		Entry(nil, kindUnclassified, "unclassified", "unknown"),
	)

	DescribeTable("maps an error onto the contract by type",
		func(err error, want *errclass.Kind) {
			Expect(classifier.Classify(err)).To(Equal(want))
		},
		Entry("every notification symbol failed", kindSymbolConfig.Errorf("no symbols registered for notifications (2 symbols all failed to resolve)"), kindSymbolConfig),
		Entry("hostAMS does not parse", kindInvalidHostAMS.Errorf("hostAMS %q is not a valid AMS NetID: %w", "1.2", errors.New("bad")), kindInvalidHostAMS),
		Entry("targetAMS does not parse", kindInvalidTargetAMS.Errorf("targetAMS %q is not a valid AMS NetID: %w", "1.2", errors.New("bad")), kindInvalidTargetAMS),
		Entry("go-ads rejected the session options", sessionCreateError(errors.New("remote.IP must be set")), kindSessionCreateFailed),
		Entry("router answered nothing", fmt.Errorf("connect: %w", adsLib.CodeRouterUnresponsive), kindTargetUnreachable),
		Entry("TCP dial failed", fmt.Errorf("connect: %w", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}), kindTargetUnreachable),
		Entry("UDP exchange timed out", fmt.Errorf("identify: %w", udpTimeout), kindTargetUnreachable),
		Entry("target discovery timed out while creating the session",
			sessionCreateError(fmt.Errorf("discovery failed: identify: %w", udpTimeout)), kindTargetUnreachable),
		Entry("target discovery refused while creating the session",
			sessionCreateError(fmt.Errorf("discovery failed: identify: %w", udpRefused)), kindTargetUnreachable),
		// The error of go-ads v2.4.0 session.go:387.
		Entry("a device that reports no TwinCAT version, with runtimePort 0",
			sessionCreateError(&adsLib.Error{
				Code: adsLib.CodeTargetDiscoveryFailed, Op: "NewSession",
				Err: errors.New("10.13.37.52 (CX-1234) reports no TwinCAT version; set remote.AMS.Port (801 TC2, 851 TC3)"),
			}),
			kindTargetPortNotFound),
		Entry("target discovery whose UDP exchange timed out, with its code",
			sessionCreateError(&adsLib.Error{Code: adsLib.CodeTargetDiscoveryFailed, Op: "IdentifyRemote", Err: udpTimeout}),
			kindTargetUnreachable),
		Entry("a refused TCP read is not an unanswered UDP exchange",
			&net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNREFUSED}}, kindUnclassified),
		Entry("TCP socket timed out on a live session", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, kindReadTimeout),
		Entry("subscribe stranded by a cache reload", fmt.Errorf("symbol %q: %w", "MAIN.a", adsLib.CodeNotifSymbolVanished), kindInternalBug),
		Entry("route not served, though the transport closed too", fmt.Errorf("%w: %w", adsLib.CodeRouteNotServed, adsLib.CodeTCPClosed), kindRouteFault),
		Entry("runtime not in RUN", fmt.Errorf("route is served but %w (ADS state 15)", adsLib.CodeRuntimeNotRunning), kindPLCNotRunning),
		Entry("router rejected the port", adsLib.AMSError{Code: adsLib.ReturnCodeGlobalTargetPortNotFound}, kindTargetPortNotFound),
		Entry("device rejected the port", fmt.Errorf("read: %w", adsLib.ReturnCodeGlobalTargetPortNotFound), kindTargetPortNotFound),
		Entry("symbol not found", fmt.Errorf("GetSymbolInfoByName failed: %w", adsLib.ReturnCodeDeviceSymbolNoFound), kindSymbolConfig),
		Entry("batch symbol unresolved", fmt.Errorf("item: %w", adsLib.CodeSymbolNotFound), kindSymbolConfig),
		Entry("batch read without a result for the item", adsLib.CodeReadNoResult, kindReadGap),
		Entry("batch read value that did not parse", fmt.Errorf("item: %w", adsLib.CodeValueUnparsable), kindReadGap),
		Entry("batch read symbol removed from the cache", adsLib.CodeSymbolCacheStranded, kindSymbolCacheMiss),
		Entry("notification symbol subscribed twice", fmt.Errorf("symbol %q: %w", "MAIN.a", adsLib.CodeNotifDuplicate), kindSymbolConfig),
		Entry("notification symbol removed by an online change", adsLib.CodeSymbolRemovedByOnlineChange, kindSymbolConfig),
		Entry("notification on a second update channel", adsLib.CodeNotifChannelMismatch, kindInternalBug),
		Entry("batch subscribe aborted after a transport failure",
			fmt.Errorf("%w: batch aborted at item %d", adsLib.CodeNotifAddTransportFailed, 3), kindConnectionDropped),
		Entry("batch subscribe whose transport closed", fmt.Errorf("%w: %w", adsLib.CodeNotifAddTransportFailed, adsLib.CodeTCPClosed), kindConnectionDropped),
		Entry("transport closed", fmt.Errorf("read: %w", adsLib.CodeTCPClosed), kindConnectionDropped),
		Entry("established connection dropped", adsLib.CodeTCPDroppedEstablished, kindConnectionDropped),
		Entry("session disconnected", adsLib.CodeSessionDisconnected, kindConnectionDropped),
		Entry("a go-ads error, by its code", fmt.Errorf("read: %w", &adsLib.Error{Code: adsLib.CodeTCPReadFailed, Err: io.EOF}), kindConnectionDropped),
		Entry("request deadline", fmt.Errorf("read: %w", context.DeadlineExceeded), kindReadTimeout),
		Entry("request timeout, by its code", &adsLib.Error{Code: adsLib.CodeRequestTimeout}, kindReadTimeout),
		Entry("a socket read that did not time out", &net.OpError{Op: "read", Net: "tcp", Err: io.EOF}, kindUnclassified),
		Entry("anything else", errors.New("boom"), kindUnclassified),
	)

	It("keeps the Kind an error was created with, whatever it wraps", func() {
		Expect(classifier.Classify(kindSymbolConfig.Errorf("boom"))).To(Equal(kindSymbolConfig))
		Expect(classifier.Classify(kindSymbolConfig.Errorf("x: %w", adsLib.CodeTCPClosed))).To(Equal(kindSymbolConfig))
	})

	DescribeTable("matches route faults by their code, and only those",
		func(err error, want *errclass.Kind) {
			Expect(classifier.Classify(err)).To(Equal(want))
		},
		Entry("PLC refused the registration", errRouteRefused, kindRouteFault),
		Entry("route registered but never served, though the probe saw a closed transport", errRouteNeverServed, kindRouteFault),
		Entry("a deaf router is not a route fault, though go-ads wrapped it in a registration error", errRouteDeafRouter, kindTargetUnreachable),
		Entry("a registration that no device answered over UDP", errRouteUnanswered, kindTargetUnreachable),
		Entry("a redial after registration that was refused",
			fmt.Errorf("connect: %w", &adsLib.Error{Code: adsLib.CodeTCPDialFailed, Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}),
			kindTargetUnreachable),
		Entry("a registration whose probe connection dropped", fmt.Errorf("connect: %w", &adsLib.Error{Code: adsLib.CodeTCPClosed}), kindConnectionDropped),
		Entry("route-registration text without a code", errors.New("route registration failed with error code: 1796"), kindUnclassified),
		Entry("other codes still classify", fmt.Errorf("connect: %w", adsLib.CodeRuntimeNotRunning), kindPLCNotRunning),
	)

	// The predicates decide retries and log levels; the classifier decides the
	// logged Kind. Where a predicate holds, in the order logConnectFailure tries
	// them, the classifier has to agree, or a line would say one cause and the
	// code act on another.
	DescribeTable("agrees with the control-flow predicates where they hold",
		func(err error, want *errclass.Kind) {
			var got *errclass.Kind
			switch {
			case isRouteFault(err):
				got = kindRouteFault
			case isTransportGone(err):
				got = kindConnectionDropped
			case isReadTimeout(err):
				got = kindReadTimeout
			}
			Expect(got).To(Equal(want), "predicate verdict")
			if want != nil {
				Expect(classifier.Classify(err)).To(Equal(want))
			}
		},
		Entry("route not served, though the transport closed too",
			fmt.Errorf("%w: %w", adsLib.CodeRouteNotServed, adsLib.CodeTCPClosed), kindRouteFault),
		Entry("PLC refused the registration", errRouteRefused, kindRouteFault),
		Entry("route registered but never served, though the probe saw a closed transport", errRouteNeverServed, kindRouteFault),
		Entry("a deaf router wrapped in a registration error", errRouteDeafRouter, nil),
		Entry("transport closed", fmt.Errorf("read: %w", adsLib.CodeTCPClosed), kindConnectionDropped),
		Entry("session disconnected", fmt.Errorf("read: %w", adsLib.CodeSessionDisconnected), kindConnectionDropped),
		Entry("established connection dropped", adsLib.CodeTCPDroppedEstablished, kindConnectionDropped),
		Entry("request deadline", fmt.Errorf("read: %w", context.DeadlineExceeded), kindReadTimeout),
		Entry("TCP socket deadline", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, kindReadTimeout),
	)

	DescribeTable("reasonKinds maps go-ads session-event reasons",
		func(reason adsLib.Reason, want *errclass.Kind) {
			Expect(reasonKinds[string(reason)]).To(Equal(want))
		},
		Entry("symbol not found", adsLib.ReasonSymbolNotFound, kindSymbolConfig),
		Entry("symbol not active", adsLib.ReasonSymbolNotActive, kindSymbolConfig),
		Entry("heartbeat silent", adsLib.ReasonHeartbeatSilent, kindHeartbeatObserveOnly),
		Entry("an unmapped reason", adsLib.ReasonReloadCapExhausted, nil),
	)
})

var _ = Describe("go-ads record classification", func() {
	It("has a rule for every code in codeKindContract, and no other", func() {
		Expect(classifier.AttrValues("code")).To(ConsistOf(slices.Collect(maps.Keys(codeKindContract))))
		Expect(classifier.Messages()).To(BeEmpty(), "go-ads message texts are not stable; match the code")
	})

	for code, want := range codeKindContract {
		It("tags a go-ads record with the code "+code+" as "+want.String()+", whatever its message and error", func() {
			Expect(goADSRecord(slog.LevelWarn, "any text", "code", code, "category", "x")).To(haveKind(want))
			// An error that would classify differently must not win over the code.
			Expect(goADSRecord(slog.LevelError, "any text", "code", code, "error", adsLib.CodeRuntimeNotRunning)).
				To(haveKind(want))
		})

		wantErr := want
		if k, ok := errorKindContract[code]; ok {
			wantErr = k
		}
		It("gives an error with the code "+code+" the Kind "+wantErr.String(), func() {
			err := fmt.Errorf("op: %w", &adsLib.Error{Code: adsLib.Code(code), Err: errors.New("cause")})
			Expect(classifier.Classify(err)).To(Equal(wantErr))
		})
	}

	It("tags a record whose error is a router that answers nothing as target_unreachable, whatever its code", func() {
		rec := goADSRecord(slog.LevelWarn, "any text", "code", string(adsLib.CodeNotifHeartbeatSilent),
			"error", &adsLib.Error{Code: adsLib.CodeRouterUnresponsive})
		Expect(rec).To(haveKind(kindTargetUnreachable))
	})

	It("tags a record whose code says the return code decides by the PLC's return code", func() {
		rec := goADSRecord(slog.LevelWarn, "the PLC refused a read item", "code", string(adsLib.CodeReadItemFailed),
			"ads_code", "0x0710", "error", adsLib.ReturnCodeDeviceSymbolNoFound)
		Expect(rec).To(haveKind(kindSymbolConfig))
	})

	It("tags a record with a deliberately unclassified code by its error", func() {
		rec := goADSRecord(slog.LevelWarn, "symbols or datatypes could not be loaded from the PLC",
			"code", string(adsLib.CodeSymbolLoadFailed), "error", adsLib.CodeTCPClosed)
		Expect(rec).To(haveKind(kindConnectionDropped))
	})

	It("classifies an unlisted record by its error value", func() {
		rec := goADSRecord(slog.LevelWarn, "send request failed",
			"error", adsLib.AMSError{Code: adsLib.ReturnCodeGlobalTargetPortNotFound})
		Expect(rec).To(haveKind(kindTargetPortNotFound))
	})

	It("finds the error among the attributes a logger was built with", func() {
		log, recs := capturingLogger()
		classified(log).Slog().With("err", adsLib.CodeTCPClosed).Warn("some go-ads warning")
		Expect((*recs)[0]).To(haveKind(kindConnectionDropped))
	})

	It("tags a record it cannot classify as unclassified", func() {
		Expect(goADSRecord(slog.LevelWarn, "something go-ads never said before", "count", 3)).
			To(haveKind(kindUnclassified))
	})

	It("leaves info and debug records untagged", func() {
		for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
			rec := goADSRecord(level, "the session lost its connection", "code", string(adsLib.CodeSessionDisconnected))
			Expect(rec.Attrs).NotTo(HaveKey("error_kind"))
			Expect(rec.Attrs).NotTo(HaveKey("error_owner"))
		}
	})
})

var _ = Describe("go-ads code table guard", func() {
	It("has a rule or a reason for every warning and error code of the pinned go-ads", func() {
		// A go-ads bump that adds a code fails here, so that it gets a row in
		// codeKinds or an entry in deliberatelyUnclassified. One that drops a
		// code fails to compile, or fails here as stale.
		categories, version := goADSCodes()

		var uncovered, stale, notWarnings []string
		for code, category := range categories {
			_, ruled := codeKindContract[code]
			_, listed := deliberatelyUnclassified[code]
			switch {
			case category == "event":
				// Logged at Info, which the bridge does not classify.
				if ruled || listed {
					notWarnings = append(notWarnings, code)
				}
			case !ruled && !listed:
				uncovered = append(uncovered, code)
			case ruled && listed:
				stale = append(stale, code)
			}
		}
		for code := range deliberatelyUnclassified {
			if _, ok := categories[code]; !ok {
				stale = append(stale, code)
			}
		}
		Expect(uncovered).To(BeEmpty(), "go-ads %s codes with neither a row in codeKinds nor an entry in deliberatelyUnclassified", version)
		Expect(stale).To(BeEmpty(), "deliberatelyUnclassified entries that go-ads %s no longer has, or that codeKinds also maps", version)
		Expect(notWarnings).To(BeEmpty(), "go-ads %s event codes, which are logged at Info only", version)
	})

	It("finds no warning or error in the pinned go-ads source that is logged without a code", func() {
		// go-ads v2.4.0 logs every warning and error through logCode, which
		// adds the code. One logged with a literal message would get no rule.
		Expect(goADSLogMessages(goADSSource())).To(BeEmpty())
	})
})

// goADSModule returns the directory and version of the pinned go-ads module.
// It fails the spec if the module is not in the module cache.
func goADSModule() (string, string) {
	out, err := exec.Command("go", "list", "-m", "-json", "github.com/RuneRoven/go-ads/v2").Output()
	Expect(err).NotTo(HaveOccurred())
	var mod struct{ Dir, Version string }
	Expect(json.Unmarshal(out, &mod)).To(Succeed())
	Expect(mod.Dir).NotTo(BeEmpty(), "go-ads %s is not in the module cache; run go mod download", mod.Version)
	return mod.Dir, mod.Version
}

// goADSCodeRow matches a row of the code table in go-ads' ERRORS.md and
// captures the code and its category.
var goADSCodeRow = regexp.MustCompile("(?m)^\\| `([a-z0-9_.]+)` \\| ([^|]+?) \\|")

// goADSCodeConst matches a Code constant in the go-ads source and captures
// its value.
var goADSCodeConst = regexp.MustCompile(`(?m)^\s+Code[A-Za-z0-9]+\s+Code = "([a-z0-9_.]+)"`)

// goADSCodes returns the category of every code of the pinned go-ads module,
// read from its ERRORS.md, and the module's version. It fails the spec if
// ERRORS.md lists other codes than the source defines.
func goADSCodes() (map[string]string, string) {
	dir, version := goADSModule()
	doc, err := os.ReadFile(filepath.Join(dir, "ERRORS.md"))
	Expect(err).NotTo(HaveOccurred())

	categories := map[string]string{}
	for _, m := range goADSCodeRow.FindAllStringSubmatch(string(doc), -1) {
		categories[m[1]] = m[2]
	}
	Expect(categories).NotTo(BeEmpty(), "no codes in go-ads %s ERRORS.md", version)

	var defined []string
	for _, m := range goADSCodeConst.FindAllStringSubmatch(goADSSource(), -1) {
		defined = append(defined, m[1])
	}
	Expect(slices.Collect(maps.Keys(categories))).To(ConsistOf(defined),
		"go-ads %s ERRORS.md and its Code constants differ", version)
	return categories, version
}

// goADSSource returns the non-test Go source of the pinned go-ads module.
func goADSSource() string {
	dir, _ := goADSModule()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	Expect(err).NotTo(HaveOccurred())
	Expect(files).NotTo(BeEmpty(), "no Go files in %s", dir)
	var src strings.Builder
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		Expect(err).NotTo(HaveOccurred())
		src.Write(b)
	}
	return src.String()
}

// goLiteral matches a Go interpreted string literal.
const goLiteral = `("(?:[^"\\\n]|\\.)*")`

var (
	// goADSLogCalls match the message of a go-ads warning or error that is a
	// string literal: the first argument of Warn, Error and the go-ads helpers
	// that pass their msg on to them, the second of WarnContext and
	// ErrorContext, and a literal assigned to msg, which go-ads passes to Warn
	// or Error later.
	goADSLogCalls = []*regexp.Regexp{
		regexp.MustCompile(`\.(?:Warn|Error|logAttempt|warnInferenceOnce)\(\s*` + goLiteral),
		regexp.MustCompile(`\.(?:WarnContext|ErrorContext)\([^,()]+,\s*` + goLiteral),
		regexp.MustCompile(`\bmsg :?= ` + goLiteral),
	}
	// goADSLevelLog matches Log and LogAttrs, whose level is a variable or
	// function call as often as a constant. Only trace, debug and info
	// constants are skipped.
	goADSLevelLog = regexp.MustCompile(`\.Log(?:Attrs)?\([^,()]+(?:\(\))?,\s*([^,]+?),\s*` + goLiteral)
	belowWarn     = regexp.MustCompile(`Level(?:Trace|Debug|Info)\b`)
)

// goADSLogMessages returns the literal messages of the warnings and errors in
// src.
func goADSLogMessages(src string) map[string]bool {
	found := map[string]bool{}
	add := func(lit string) {
		msg, err := strconv.Unquote(lit)
		Expect(err).NotTo(HaveOccurred(), lit)
		found[msg] = true
	}
	for _, re := range goADSLogCalls {
		for _, m := range re.FindAllStringSubmatch(src, -1) {
			add(m[1])
		}
	}
	for _, m := range goADSLevelLog.FindAllStringSubmatch(src, -1) {
		if !belowWarn.MatchString(m[1]) {
			add(m[2])
		}
	}
	return found
}

var _ = Describe("plugin log lines carry their class", func() {
	It("tags a symbol go-ads skipped in a batch read as a read gap", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log)}

		a.logBatchFailures(&BatchReadError{Requested: 3, Failed: []NotifyResult{
			{SymbolName: "MAIN.gap", Skipped: adsLib.CodeReadNoResult},
			{SymbolName: "MAIN.typo", Code: 0x710},
		}})

		Expect(*recs).To(ConsistOf(
			SatisfyAll(HaveField("Msg", ContainSubstring("MAIN.gap")), haveKind(kindReadGap)),
			SatisfyAll(HaveField("Msg", ContainSubstring("MAIN.typo")), haveKind(kindSymbolConfig)),
		))
	})

	It("tags a batch-read symbol go-ads could not resolve as symbol configuration, not a read gap", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log)}

		a.logBatchFailures(&BatchReadError{Requested: 2, Failed: []NotifyResult{{
			SymbolName: "MAIN.typo",
			Skipped:    fmt.Errorf("%w: %w", adsLib.CodeSymbolNotFound, adsLib.ReturnCodeDeviceSymbolNoFound),
		}}})

		Expect(*recs).To(ConsistOf(haveKind(kindSymbolConfig)))
	})

	It("tags a notification stranded by a cache reload as a bug, with the symbol in the message", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{
			Log:              classified(log),
			Symbols:          []PlcSymbol{{Name: "MAIN.ok"}, {Name: "MAIN.a"}},
			NotificationChan: make(chan *Update, 8),
			client: &fakeClient{notifyResults: []NotifyResult{
				{SymbolName: "MAIN.ok", Registered: true},
				{SymbolName: "MAIN.a", Skipped: fmt.Errorf("symbol %q: %w", "MAIN.a", adsLib.CodeNotifSymbolVanished)},
			}},
		}
		a.NotificationChan <- &Update{Variable: "MAIN.ok", Value: "1"}

		Expect(a.setupNotifications(context.Background())).To(Succeed())

		Expect(*recs).To(ContainElement(SatisfyAll(
			HaveField("Msg", HavePrefix(`notification symbol "MAIN.a" skipped (check symbol name): `)),
			haveKind(kindInternalBug),
		)))
	})

	DescribeTable("logReadFailure",
		func(err error, want *errclass.Kind) {
			log, recs := capturingLogger()
			a := &AdsCommInput{Log: classified(log), client: &fakeClient{}}

			a.logReadFailure(2, err)

			Expect(*recs).To(ConsistOf(haveKind(want)))
		},
		Entry("PLC did not answer in time", fmt.Errorf("read: %w", context.DeadlineExceeded), kindReadTimeout),
		Entry("connection dropped", adsLib.CodeTCPClosed, kindConnectionDropped),
		Entry("anything else", errors.New("boom"), kindUnclassified),
	)

	It("logs a timeout whose error also wraps a closed transport as the timeout warning", func() {
		// isReadTimeout decides the message and the level; the classifier, which
		// tries the transport rules first, decides the Kind.
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log), client: &fakeClient{}}

		a.logReadFailure(2, fmt.Errorf("read: %w: %w", context.DeadlineExceeded, adsLib.CodeTCPClosed))

		Expect(*recs).To(ConsistOf(SatisfyAll(
			HaveField("Level", slog.LevelWarn),
			HaveField("Msg", HavePrefix("the PLC did not answer the read of 2 symbols within requestTimeout")),
			haveKind(kindConnectionDropped),
		)))
	})

	DescribeTable("logConnectFailure",
		func(err error, want *errclass.Kind) {
			log, recs := capturingLogger()
			a := &AdsCommInput{Log: classified(log), TargetIP: "1.2.3.4", TargetPort: 48898, RuntimePort: 851}

			a.logConnectFailure(err)

			Expect(*recs).To(ConsistOf(haveKind(want)))
		},
		Entry("route not served", fmt.Errorf("connect: %w", adsLib.CodeRouteNotServed), kindRouteFault),
		Entry("route registration refused", errRouteRefused, kindRouteFault),
		Entry("route registered but never served", errRouteNeverServed, kindRouteFault),
		Entry("transport dropped", adsLib.CodeTCPClosed, kindConnectionDropped),
		Entry("dial failed", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, kindTargetUnreachable),
		Entry("unrecognized", errors.New("ADS error 0x706"), kindUnclassified),
		Entry("a dropped transport around a stopped runtime", fmt.Errorf("%w: %w", adsLib.CodeTCPClosed, adsLib.CodeRuntimeNotRunning), kindPLCNotRunning),
	)

	It("gives the plugin line and the returned error the same error_kind", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log), TargetIP: "1.2.3.4", TargetPort: 48898, RuntimePort: 851}
		err := fmt.Errorf("%w: %w", adsLib.CodeTCPClosed, adsLib.CodeRuntimeNotRunning)

		a.logConnectFailure(err)
		returned := classifier.EnrichForLog(err)

		Expect(*recs).To(ConsistOf(haveKind(kindPLCNotRunning)))
		Expect(returned.Error()).To(HavePrefix("[error_kind=ads::plc_not_running error_owner=user] "))
	})

	It("tags notification symbols the PLC did not register as symbol configuration", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{
			Log:              classified(log),
			Symbols:          []PlcSymbol{{Name: "MAIN.ok"}, {Name: "MAIN.typo"}, {Name: "MAIN.refused"}},
			NotificationChan: make(chan *Update, 8),
			client: &fakeClient{notifyResults: []NotifyResult{
				{SymbolName: "MAIN.ok", Registered: true},
				{SymbolName: "MAIN.typo", Skipped: fmt.Errorf("resolve symbol %q: %w", "MAIN.typo", adsLib.ReturnCodeDeviceSymbolNoFound)},
				{SymbolName: "MAIN.refused", Code: 0x710},
			}},
		}
		a.NotificationChan <- &Update{Variable: "MAIN.ok", Value: "1"}

		Expect(a.setupNotifications(context.Background())).To(Succeed())

		warns := 0
		for _, r := range *recs {
			if r.Level >= slog.LevelWarn {
				warns++
				Expect(r).To(haveKind(kindSymbolConfig))
			}
		}
		Expect(warns).To(Equal(2))
	})

	It("fails the connect as symbol configuration when no notification symbol registered, after logging each cause", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{
			Log:     classified(log),
			Symbols: []PlcSymbol{{Name: "MAIN.typo"}, {Name: "MAIN.stranded"}},
			client: &fakeClient{notifyResults: []NotifyResult{
				{SymbolName: "MAIN.typo", Skipped: fmt.Errorf("resolve symbol %q: %w", "MAIN.typo", adsLib.ReturnCodeDeviceSymbolNoFound)},
				{SymbolName: "MAIN.stranded", Skipped: fmt.Errorf("symbol %q: %w", "MAIN.stranded", adsLib.CodeNotifSymbolVanished)},
			}},
		}

		err := classifier.EnrichForLog(a.setupNotifications(context.Background()))

		Expect(classifier.Classify(err)).To(Equal(kindSymbolConfig))
		Expect(err.Error()).To(HavePrefix("[error_kind=ads::symbol_config error_owner=user] "))
		Expect(*recs).To(ContainElements(
			SatisfyAll(HaveField("Msg", ContainSubstring("MAIN.typo")), haveKind(kindSymbolConfig)),
			SatisfyAll(HaveField("Msg", ContainSubstring("MAIN.stranded")), haveKind(kindInternalBug)),
		))
	})

	DescribeTable("returns a configuration error from the constructor with its Kind in the text",
		func(yaml string, want *errclass.Kind) {
			conf, err := adsConf.ParseYAML(yaml, nil)
			Expect(err).NotTo(HaveOccurred())

			_, err = NewAdsCommInput(conf, service.MockResources())

			Expect(err).To(HaveOccurred())
			Expect(classifier.Classify(err)).To(Equal(want))
			Expect(err.Error()).To(HavePrefix(fmt.Sprintf("[error_kind=%s error_owner=%s] ", want, want.Owner())))
			Expect(strings.Count(err.Error(), "[error_kind=")).To(Equal(1))
		},
		Entry("hostAMS that is not a NetID", "targetAddress: 1.2.3.4\nhostAMS: 1.2\nunifiedAddress: [MAIN.a]\n", kindInvalidHostAMS),
		Entry("targetAMS that is not a NetID", "targetAddress: 1.2.3.4\ntargetAMS: 1.2\nunifiedAddress: [MAIN.a]\n", kindInvalidTargetAMS),
		Entry("no symbols", "targetAddress: 1.2.3.4\nunifiedAddress: []\n", kindSymbolConfig),
		Entry("targetAddress that is not an IP", "targetAddress: plc\nunifiedAddress: [MAIN.a]\n", kindInvalidConfig),
		Entry("runtimePort out of range", "targetAddress: 1.2.3.4\nruntimePort: 70000\nunifiedAddress: [MAIN.a]\n", kindInvalidConfig),
		Entry("hostPort out of range", "targetAddress: 1.2.3.4\nhostPort: 70000\nunifiedAddress: [MAIN.a]\n", kindInvalidConfig),
		Entry("hostIP that is not an IP", "targetAddress: 1.2.3.4\nhostIP: host\nunifiedAddress: [MAIN.a]\n", kindInvalidConfig),
		Entry("negative duration", "targetAddress: 1.2.3.4\nmaxReconnectInterval: -5s\nunifiedAddress: [MAIN.a]\n", kindInvalidConfig),
		Entry("unsupported heartbeatRecovery", "targetAddress: 1.2.3.4\nheartbeatRecovery: restart\nunifiedAddress: [MAIN.a]\n", kindInvalidConfig),
	)

	It("tags a symbol whose metadata did not resolve by its error", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log), Symbols: []PlcSymbol{{Name: "MAIN.typo"}}, client: &fakeClient{}}

		a.initSymbolIndex(context.Background())

		Expect(*recs).To(ConsistOf(haveKind(kindSymbolConfig)))
	})

	// Each reason in reasonKinds, since a rebuild line carrying one fixed Kind
	// would pass for any single reason.
	DescribeTable("tags the rebuild line with the class of the go-ads reason",
		func(reason adsLib.Reason, want *errclass.Kind) {
			log, recs := capturingLogger()
			a := &AdsCommInput{Log: classified(log)}

			a.onSessionEvent(SessionEventSubscriptionsDead, string(reason))

			Expect(*recs).To(ConsistOf(SatisfyAll(
				HaveField("Level", slog.LevelError),
				haveKind(want),
			)))
		},
		Entry("symbol not found", adsLib.ReasonSymbolNotFound, kindSymbolConfig),
		Entry("symbol not active", adsLib.ReasonSymbolNotActive, kindSymbolConfig),
		Entry("heartbeat silent", adsLib.ReasonHeartbeatSilent, kindHeartbeatObserveOnly),
		Entry("an unmapped reason", adsLib.ReasonReloadCapExhausted, kindUnclassified),
	)

	It("tags an unhandled session event as an internal bug", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log)}

		a.onSessionEvent(SessionEvent(99), "new-reason")

		Expect(*recs).To(ConsistOf(haveKind(kindInternalBug)))
	})

	It("tags a failed close", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log), client: &fakeClient{closeErr: errors.New("boom")}}

		Expect(a.Close(context.Background())).To(HaveOccurred())

		Expect(*recs).To(ContainElement(SatisfyAll(HaveField("Level", slog.LevelError), haveKind(kindCloseFailed))))
	})

	It("prefixes a failed Connect with its class for the Benthos core line", func() {
		// Port 1 on loopback refuses at once, so this needs no PLC.
		a := &AdsCommInput{
			Log: classified(testLog()), TargetIP: "127.0.0.1", TargetPort: 1, TargetAMS: "127.0.0.1.1.1",
			RuntimePort: 851, HostAMS: "auto", HostIP: "auto", RequestTimeout: time.Second,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		err := a.Connect(ctx)

		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(HavePrefix("[error_kind=ads::target_unreachable error_owner=user] "))
		Expect(isRouteFault(err)).To(BeFalse(), "the connect gate still sees the wrapped error")
	})

	It("prefixes a Connect error only once", func() {
		err := classifier.EnrichForLog(classifier.EnrichForLog(adsLib.CodeTCPClosed))
		Expect(strings.Count(err.Error(), "[error_kind=")).To(Equal(1))
		Expect(err).To(MatchError(adsLib.CodeTCPClosed))
	})
})

// The eight message forms of Sentry issue UMH-CORE-45M, rebuilt from the raw
// lines. None is a fault only UMH can fix, so none may be bug or unknown.
var _ = Describe("UMH-CORE-45M message forms", func() {
	notReported := HaveField("Attrs", HaveKeyWithValue("error_owner", "user"))

	It("discovery timeout: Failed to connect to ads (identify got no answer)", func() {
		err := classifier.EnrichForLog(fmt.Errorf("creating the ADS session failed: %w",
			fmt.Errorf("ads: NewSession: target AMS address incomplete and discovery failed "+
				"(set remote.AMS explicitly if the device does not answer the identify service): %w",
				fmt.Errorf("identify 10.13.37.52: no answer after 3 attempts: %w", udpTimeout))))
		Expect(err.Error()).To(HavePrefix("[error_kind=ads::target_unreachable error_owner=user] "))
	})

	// Since go-ads v2.4.0 the records carry a code, and the message is the
	// code's catalog text.
	It("heartbeat", func() {
		Expect(goADSRecord(slog.LevelError,
			"no notification heartbeat within the allowed window; re-subscribing",
			"code", "ads.notif.heartbeat_silent", "category", "transient",
			"cycle", 2*time.Second, "missedTicks", 5)).To(SatisfyAll(notReported, haveKind(kindHeartbeatResubscribe)))
	})

	It("connection dropped", func() {
		Expect(goADSRecord(slog.LevelWarn, "the PLC closed a connection that had carried frames",
			"code", "ams.tcp.dropped_established", "category", "transient",
			"error", io.EOF, "framesPeer", 0)).To(SatisfyAll(notReported, haveKind(kindConnectionDropped)))
	})

	It("session disconnected", func() {
		Expect(goADSRecord(slog.LevelWarn, "the session lost its connection; no data is read until it reconnects",
			"code", "ads.session.disconnected", "category", "transient",
			"flapCount", 2)).To(SatisfyAll(notReported, haveKind(kindSessionDisconnected)))
	})

	It("target port not found", func() {
		Expect(goADSRecord(slog.LevelError, "send request failed",
			"error", adsLib.AMSError{Code: adsLib.ReturnCodeGlobalTargetPortNotFound})).
			To(SatisfyAll(notReported, haveKind(kindTargetPortNotFound)))
	})

	It("reconnect failing", func() {
		Expect(goADSRecord(slog.LevelWarn, "a reconnect attempt failed; retrying",
			"code", "ads.session.reconnect_failed", "category", "transient",
			"stage", "route", "error", errRouteUnanswered, "attempt", 1)).To(notReported)
	})

	It("symbol not found", func() {
		Expect(goADSRecord(slog.LevelWarn, "the PLC refused a symbol lookup by name",
			"code", "ads.symbol.lookup_failed", "category", "config", "ads_code", "0x0710",
			"error", fmt.Errorf("GetSymbolInfoByName(.SCADA.PD.Hubzahl_Soll): %w", adsLib.ReturnCodeDeviceSymbolNoFound),
			"symbol", ".SCADA.PD.Hubzahl_Soll")).To(SatisfyAll(notReported, haveKind(kindSymbolConfig)))
	})

	It("route registration", func() {
		log, recs := capturingLogger()
		a := &AdsCommInput{Log: classified(log), TargetIP: "192.168.40.25", TargetPort: 48898, RuntimePort: 801}
		err := errRouteRefused

		a.logConnectFailure(err)
		returned := classifier.EnrichForLog(err)

		Expect(*recs).To(ConsistOf(SatisfyAll(notReported, haveKind(kindRouteFault))))
		Expect(returned.Error()).To(HavePrefix("[error_kind=ads::route_fault error_owner=user] "))
	})
})

func testLog() *service.Logger {
	log, _ := capturingLogger()
	return log
}

// codeKindContract is the Kind that a go-ads record with each code must get.
// It is part of the contract with umh-core, so a row of codeKinds that
// changes its Kind fails a test.
var codeKindContract = map[string]*errclass.Kind{
	"ams.router.unresponsive":                 kindTargetUnreachable,
	"ams.route.not_served":                    kindRouteFault,
	"ams.route.activation_failed":             kindRouteFault,
	"ams.route.register_failed":               kindRouteFault,
	"ams.route.silent":                        kindRouteFault,
	"ams.route.peer_route":                    kindRouteFault,
	"ads.session.local_handshake_failed":      kindRouteFault,
	"ams.target.port_not_found":               kindTargetPortNotFound,
	"ams.target.discovery_failed":             kindTargetPortNotFound,
	"ams.target.netid_mismatch":               kindInvalidTargetAMS,
	"ams.target.unreachable":                  kindInvalidTargetAMS,
	"ams.tcp.dial_failed":                     kindTargetUnreachable,
	"ads.runtime.not_running":                 kindPLCNotRunning,
	"ads.notif.paused_not_running":            kindPLCNotRunning,
	"ads.capability.no_online_change_counter": kindPLCCapabilityMissing,
	"ams.router.mailbox_full":                 kindPLCOverloaded,
	"ams.router.memory_falling":               kindPLCOverloaded,
	"ams.router.memory_low":                   kindPLCOverloaded,
	"ams.router.memory_nearly_full":           kindPLCOverloaded,
	"ams.router.memory_quarter":               kindPLCOverloaded,
	"ams.queue.notif_overflow":                kindPLCOverloaded,
	"ams.queue.recv_overflow":                 kindPLCOverloaded,
	"ads.notif.delivery_slow":                 kindPLCOverloaded,
	"ads.notif.dropped_after_restore":         kindPLCOverloaded,
	"ads.notif.recovery_flapping":             kindPLCOverloaded,
	"ads.notif.cycle_below_first_task":        kindInvalidConfig,
	"ads.notif.cycle_ignored_incontext":       kindInvalidConfig,
	"ads.notif.cycle_oversampled":             kindInvalidConfig,
	"ads.notif.incontext_by_cycle":            kindInvalidConfig,
	"ads.notif.incontext_fallback":            kindInvalidConfig,
	"ads.notif.risk_fast_first_task":          kindInvalidConfig,
	"ads.notif.risk_onchange_load":            kindInvalidConfig,
	"ads.notif.risk_router_fill":              kindInvalidConfig,
	"ads.notif.risk_unbatched":                kindInvalidConfig,
	"ads.config.option_clamped":               kindInvalidConfig,
	"ads.symbol.not_found":                    kindSymbolConfig,
	"ads.symbol.gone_after_reconnect":         kindSymbolConfig,
	"ads.symbol.removed_by_online_change":     kindSymbolConfig,
	"ads.symbol.base_type_inferred":           kindSymbolConfig,
	"ads.symbol.base_type_unresolved":         kindSymbolConfig,
	"ads.symbol.not_loaded":                   kindSymbolConfig,
	"ads.notif.duplicate":                     kindSymbolConfig,
	"ads.notif.subscription_dormant":          kindSymbolConfig,
	"ads.notif.heartbeat_silent":              kindHeartbeatResubscribe,
	"ads.notif.subscriptions_missing":         kindHeartbeatResubscribe,
	"ads.notif.cyclic_stalled":                kindHeartbeatResubscribe,
	"ads.notif.old_dropped":                   kindHeartbeatResubscribe,
	"ads.notif.client_unknown":                kindHeartbeatResubscribe,
	"ads.notif.heartbeat_observe_only":        kindHeartbeatObserveOnly,
	"ads.notif.resubscribe_failed":            kindResubscribeFailed,
	"ads.notif.resubscribe_empty":             kindResubscribeFailed,
	"ads.notif.resubscribe_partial":           kindResubscribeFailed,
	"ads.notif.resubscribe_dropped":           kindResubscribeFailed,
	"ads.notif.add_unbound":                   kindResubscribeFailed,
	"ads.read.no_result":                      kindReadGap,
	"ads.value.unparsable":                    kindReadGap,
	"ads.notif.consumer_slow":                 kindReadGap,
	"ads.notif.early_buffer_full":             kindReadGap,
	"ads.symbol.cache_stranded":               kindSymbolCacheMiss,
	"ads.capability.sum_unsupported":          kindBatchReadFallback,
	"ams.frame.malformed":                     kindProtocolDecode,
	"ams.frame.stream_corrupt":                kindProtocolDecode,
	"ads.notif.decode_failed":                 kindProtocolDecode,
	"ads.notif.add_reply_malformed":           kindProtocolDecode,
	"ads.read.sum_response_invalid":           kindProtocolDecode,
	"ads.symbol.array_invalid":                kindProtocolDecode,
	"ads.symbol.array_uneven":                 kindProtocolDecode,
	"ads.symbol.datatype_decode_failed":       kindProtocolDecode,
	"ads.symbol.type_cycle":                   kindProtocolDecode,
	"ads.internal.invariant":                  kindInternalBug,
	"ads.internal.panic_recovered":            kindInternalBug,
	"ams.frame.encode_failed":                 kindInternalBug,
	"ads.session.handshake_unbalanced":        kindInternalBug,
	"ads.session.reconnect_takeover":          kindInternalBug,
	"ads.config.invalid_argument":             kindInternalBug,
	"ads.config.option_rejected":              kindInternalBug,
	"ads.callback.slow":                       kindInternalBug,
	"ads.notif.channel_mismatch":              kindInternalBug,
	"ads.notif.channel_closed":                kindInternalBug,
	"ads.notif.handle_ambiguous":              kindInternalBug,
	"ads.notif.zero_handle":                   kindInternalBug,
	"ads.value.invalid_text":                  kindInternalBug,
	"ads.value.json_default":                  kindInternalBug,
	"ads.value.marshal_failed":                kindInternalBug,
	"ads.notif.symbol_vanished":               kindInternalBug,
	"ads.session.close_failed":                kindCloseFailed,
	"ads.session.close_release_cut":           kindCloseFailed,
	"ads.session.close_timeout":               kindCloseFailed,
	"ads.session.reconnect_failed":            kindReconnectFailing,
	"ads.session.reconnect_exhausted":         kindReconnectFailing,
	"ads.session.disconnected":                kindSessionDisconnected,
	"ads.session.flapping":                    kindSessionDisconnected,
	"ams.request.timeout":                     kindReadTimeout,
	"ads.notif.add_transport_failed":          kindConnectionDropped,
	"ams.tcp.dropped_established":             kindConnectionDropped,
	"ams.tcp.link_silent":                     kindConnectionDropped,
	"ams.tcp.read_failed":                     kindConnectionDropped,
	"ams.tcp.write_failed":                    kindConnectionDropped,
	"ams.tcp.closed":                          kindConnectionDropped,
	"ads.session.closed":                      kindConnectionDropped,
	"ads.session.not_connected":               kindConnectionDropped,
}

// errorKindContract are the codes whose errors must get another Kind than
// their records.
var errorKindContract = map[string]*errclass.Kind{
	"ads.session.disconnected": kindConnectionDropped,
}

// deliberatelyUnclassified are the go-ads warning and error codes that have
// no row in codeKinds, each with the reason. A record with one of them gets
// the Kind of its error, if an error rule matches, and ads::unclassified
// otherwise.
var deliberatelyUnclassified = map[string]string{
	// The PLC's return code decides the Kind (the category "by return code").
	"ads.notif.add_refused":    "classified by the PLC's return code",
	"ads.read.item_failed":     "classified by the PLC's return code",
	"ads.symbol.lookup_failed": "classified by the PLC's return code",
	"ams.request.refused":      "classified by the PLC's return code",

	// The error decides the Kind.
	"ads.notif.heartbeat_unavailable": "classified by its error; go-ads retries",
	"ads.symbol.load_failed":          "classified by its error",
	"ads.symbol.reload_failed":        "classified by its error; the symbols stay as they were",
	"ads.symbol.check_failed_reload":  "classified by its error; go-ads reloads all symbols",
	"ads.symbol.version_read_failed":  "classified by its error; go-ads continues",
	"ads.runtime.state_unavailable":   "classified by its error; go-ads continues without the state",

	// go-ads works around the cause and goes on.
	"ams.request.cancelled":                "logged only while this input closes",
	"ads.notif.add_single_retry":           "go-ads adds the refused items singly; a refusal that stands is logged per symbol",
	"ads.notif.alias_collision":            "go-ads adds the subscription again",
	"ads.notif.chunk_timeout":              "go-ads sends the chunk again at half size",
	"ads.notif.heartbeat_handle_collision": "go-ads works around the PLC",
	"ads.notif.orphan_handle":              "go-ads deletes the orphan handle",
	"ads.notif.orphan_delete_failed":       "handle housekeeping; go-ads retries",
	"ads.notif.handles_released":           "handle housekeeping",
	"ads.notif.owed_given_up":              "handle housekeeping; the orphan path deletes them",
	"ads.notif.owed_offline":               "handle housekeeping on Close",
	"ads.notif.owed_released":              "handle housekeeping",
	"ads.notif.release_aborted":            "handle housekeeping; the transport failure is logged on its own",
	"ads.notif.release_failed":             "handle housekeeping",
	"ads.notif.release_partial":            "handle housekeeping",
	"ads.symbol.handle_release_failed":     "handle housekeeping",
	"ads.read.changed_during_read":         "go-ads reads again",
	"ads.runtime.restart_unseen":           "go-ads resolves every symbol handle again",
	"ads.session.restore_slow":             "go-ads goes on restoring the subscriptions",
	"ads.symbol.changed_unsignalled":       "go-ads subscribed the symbols again",
	"ads.symbol.stale_detected":            "go-ads reloads the symbols itself; a failed reload is logged on its own",
	"ads.symbol.reload_cap_exhausted":      "go-ads reports ReasonReloadCapExhausted as a session event, which onSessionEvent logs",
	"ams.router.memory_unreadable":         "go-ads subscribes without the router check",
	"ams.route.source_ip_mismatch":         "a hint for hostIP; the connect may still succeed",
	"ams.route.peer_listen_failed":         "a local port conflict; no Kind yet",

	// Code this input does not reach.
	"ads.capability.chunked_unsupported": "this input never downloads",
	"ads.value.unserializable":           "this input never writes",
	"ads.write.item_failed":              "this input never writes",
	"ads.write.no_result":                "this input never writes",
	"ads.runtime.cpu_near_limit":         "this input does not set WithTaskMonitor",
	"ads.runtime.task_load_high":         "this input does not set WithTaskMonitor",
	"ads.runtime.task_overrun":           "this input does not set WithTaskMonitor",
	"ads.runtime.task_stats_failed":      "this input does not set WithTaskMonitor",
	"ads.runtime.task_stats_unsupported": "this input does not set WithTaskMonitor",
}
