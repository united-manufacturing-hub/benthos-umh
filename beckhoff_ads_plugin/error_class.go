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
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"

	adsLib "github.com/RuneRoven/go-ads/v2"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

// The Kinds of the warnings and errors this input logs. This input reads from
// Beckhoff PLCs over ADS, Beckhoff's protocol for its TwinCAT controllers,
// through the go-ads client library (adsLib).
//
// The Kinds and owners below are the contract umh-core relies on: umh-core
// groups and routes the lines of this input by them. Renaming a Kind or
// changing its owner changes that contract. error_class_test.go pins every
// Kind and owner.
var (
	ads = errclass.NewComponent("ads")

	kindConnectionDropped    = ads.UserKind("connection_dropped")
	kindSessionDisconnected  = ads.UserKind("session_disconnected")
	kindHeartbeatResubscribe = ads.UserKind("heartbeat_resubscribe")
	kindResubscribeFailed    = ads.UserKind("resubscribe_failed")
	kindHeartbeatObserveOnly = ads.UserKind("heartbeat_observe_only")
	kindTargetUnreachable    = ads.UserKind("target_unreachable")
	kindTargetPortNotFound   = ads.UserKind("target_port_not_found")
	kindReconnectFailing     = ads.UserKind("reconnect_failing")
	kindRouteFault           = ads.UserKind("route_fault")
	kindPLCNotRunning        = ads.UserKind("plc_not_running")
	kindPLCOverloaded        = ads.UserKind("plc_overloaded")
	kindPLCCapabilityMissing = ads.UserKind("plc_capability_missing")
	kindSymbolConfig         = ads.UserKind("symbol_config")
	kindInvalidHostAMS       = ads.UserKind("invalid_host_ams")
	kindInvalidTargetAMS     = ads.UserKind("invalid_target_ams")
	kindInvalidConfig        = ads.UserKind("invalid_config")
	kindSessionCreateFailed  = ads.UMHKind("session_create_failed")
	kindSymbolCacheMiss      = ads.UMHKind("symbol_cache_miss")
	kindNoInitialSamples     = ads.UMHKind("no_initial_samples")
	kindReadGap              = ads.UMHKind("read_gap")
	kindBatchReadFallback    = ads.UserKind("batch_read_fallback")
	kindReadTimeout          = ads.UserKind("read_timeout")
	kindCloseFailed          = ads.UserKind("close_failed")
	kindProtocolDecode       = ads.UMHKind("protocol_decode")
	kindInternalBug          = ads.UMHKind("internal_bug")
)

// codeKind is the Kind of the go-ads errors and log records with one code.
type codeKind struct {
	code adsLib.Code
	kind *errclass.Kind
}

// errorKinds are the codes whose errors get another Kind than their records
// get from codeKinds.
var errorKinds = map[adsLib.Code]*errclass.Kind{
	// The record says the session lost its connection and reconnects. A call
	// that fails with the code met a transport that is gone, which
	// isTransportGone also says.
	adsLib.CodeSessionDisconnected: kindConnectionDropped,
}

// errorKind returns the Kind of an error with the code.
func (ck codeKind) errorKind() *errclass.Kind {
	if kind, ok := errorKinds[ck.code]; ok {
		return kind
	}
	return ck.kind
}

// codeKinds gives a Kind to the go-ads codes this input can meet. Since go-ads
// v2.4.0, every error it returns is an *adsLib.Error with a code, and every
// warning and error it logs carries that code in the attribute "code". The
// message text is not stable, so this input does not match it.
//
// The codes that error_class_test.go lists in deliberatelyUnclassified have
// no row: a record with one of them gets the Kind of its error, if an error
// rule matches, and ads::unclassified otherwise.
//
// The order matters for errors only: an error can wrap an error with another
// code. A route fault comes first, because the error go-ads returns for it
// wraps the closed transport the route probe saw. The transport codes come
// last.
var codeKinds = []codeKind{
	// A router that does not answer is unreachable for a moment. The first
	// rule of classifierRules gives this Kind to an error that wraps it.
	{adsLib.CodeRouterUnresponsive, kindTargetUnreachable},

	// The PLC would not serve this input's route: no route for its NetID,
	// wrong credentials, or a route table that hands the connection to
	// another client.
	{adsLib.CodeRouteNotServed, kindRouteFault},
	{adsLib.CodeRouteActivationFailed, kindRouteFault},
	{adsLib.CodeRouteRegisterFailed, kindRouteFault},
	{adsLib.CodeRouteSilent, kindRouteFault},
	{adsLib.CodeRoutePeerRoute, kindRouteFault},
	{adsLib.CodeSessionLocalHandshakeFailed, kindRouteFault},

	// The target address.
	{adsLib.CodeTargetPortNotFound, kindTargetPortNotFound},
	// With runtimePort 0, go-ads infers the runtime port from the TwinCAT
	// version the device reports. Without a version, the user sets the port.
	// An unanswered discovery is matched by isUDPUnanswered first.
	{adsLib.CodeTargetDiscoveryFailed, kindTargetPortNotFound},
	{adsLib.CodeTargetNetIDMismatch, kindInvalidTargetAMS},
	{adsLib.CodeTargetUnreachable, kindInvalidTargetAMS},
	{adsLib.CodeTCPDialFailed, kindTargetUnreachable},

	// The PLC runtime.
	{adsLib.CodeRuntimeNotRunning, kindPLCNotRunning},
	{adsLib.CodeNotifPausedNotRunning, kindPLCNotRunning},

	// The PLC cannot carry the load. The user subscribes fewer symbols,
	// samples less often or polls.
	{adsLib.CodeRouterMailboxFull, kindPLCOverloaded},
	{adsLib.CodeRouterMemoryFalling, kindPLCOverloaded},
	{adsLib.CodeRouterMemoryLow, kindPLCOverloaded},
	{adsLib.CodeRouterMemoryNearlyFull, kindPLCOverloaded},
	{adsLib.CodeRouterMemoryQuarter, kindPLCOverloaded},
	{adsLib.CodeQueueNotifOverflow, kindPLCOverloaded},
	{adsLib.CodeQueueRecvOverflow, kindPLCOverloaded},
	{adsLib.CodeNotifDeliverySlow, kindPLCOverloaded},
	{adsLib.CodeNotifDroppedAfterRestore, kindPLCOverloaded},
	{adsLib.CodeNotifRecoveryFlapping, kindPLCOverloaded},

	// The PLC lacks a feature or does not report something. The input keeps
	// reading; nothing in this input can change it.
	{adsLib.CodeCapabilityNoOnlineChangeCounter, kindPLCCapabilityMissing},
	{adsLib.CodeRouterMemoryUnreadable, kindPLCCapabilityMissing},

	// Settings that go-ads warns would overload the PLC or deliver other
	// samples than configured. The user changes cycleTime, maxDelay or the
	// transmission mode.
	{adsLib.CodeNotifCycleBelowFirstTask, kindInvalidConfig},
	{adsLib.CodeNotifCycleIgnoredInContext, kindInvalidConfig},
	{adsLib.CodeNotifCycleOversampled, kindInvalidConfig},
	{adsLib.CodeNotifInContextByCycle, kindInvalidConfig},
	{adsLib.CodeNotifInContextFallback, kindInvalidConfig},
	{adsLib.CodeNotifRiskFastFirstTask, kindInvalidConfig},
	{adsLib.CodeNotifRiskOnChangeLoad, kindInvalidConfig},
	{adsLib.CodeNotifRiskRouterFill, kindInvalidConfig},
	{adsLib.CodeNotifRiskUnbatched, kindInvalidConfig},
	{adsLib.CodeConfigOptionClamped, kindInvalidConfig},

	// Symbols the user configured.
	{adsLib.CodeSymbolNotFound, kindSymbolConfig},
	{adsLib.CodeSymbolGoneAfterReconnect, kindSymbolConfig},
	{adsLib.CodeSymbolRemovedByOnlineChange, kindSymbolConfig},
	{adsLib.CodeSymbolBaseTypeInferred, kindSymbolConfig},
	{adsLib.CodeSymbolBaseTypeUnresolved, kindSymbolConfig},
	{adsLib.CodeSymbolNotLoaded, kindSymbolConfig},
	{adsLib.CodeNotifDuplicate, kindSymbolConfig},
	{adsLib.CodeNotifSubscriptionDormant, kindSymbolConfig},

	// Subscriptions that stopped delivering, and their recovery.
	{adsLib.CodeNotifHeartbeatSilent, kindHeartbeatResubscribe},
	{adsLib.CodeNotifSubscriptionsMissing, kindHeartbeatResubscribe},
	{adsLib.CodeNotifCyclicStalled, kindHeartbeatResubscribe},
	{adsLib.CodeNotifOldDropped, kindHeartbeatResubscribe},
	{adsLib.CodeNotifClientUnknown, kindHeartbeatResubscribe},
	{adsLib.CodeNotifHeartbeatObserveOnly, kindHeartbeatObserveOnly},
	{adsLib.CodeNotifResubscribeFailed, kindResubscribeFailed},
	{adsLib.CodeNotifResubscribeEmpty, kindResubscribeFailed},
	{adsLib.CodeNotifResubscribePartial, kindResubscribeFailed},
	{adsLib.CodeNotifResubscribeDropped, kindResubscribeFailed},
	{adsLib.CodeNotifAddUnbound, kindResubscribeFailed},

	// Values that did not reach the pipeline.
	{adsLib.CodeReadNoResult, kindReadGap},
	{adsLib.CodeValueUnparsable, kindReadGap},
	{adsLib.CodeNotifConsumerSlow, kindReadGap},
	{adsLib.CodeNotifEarlyBufferFull, kindReadGap},
	{adsLib.CodeSymbolCacheStranded, kindSymbolCacheMiss},
	{adsLib.CodeCapabilitySumUnsupported, kindBatchReadFallback},

	// Bytes from the PLC that go-ads cannot decode.
	{adsLib.CodeFrameMalformed, kindProtocolDecode},
	{adsLib.CodeFrameStreamCorrupt, kindProtocolDecode},
	{adsLib.CodeNotifDecodeFailed, kindProtocolDecode},
	{adsLib.CodeNotifAddReplyMalformed, kindProtocolDecode},
	{adsLib.CodeReadSumResponseInvalid, kindProtocolDecode},
	{adsLib.CodeSymbolArrayInvalid, kindProtocolDecode},
	{adsLib.CodeSymbolArrayUneven, kindProtocolDecode},
	{adsLib.CodeSymbolDatatypeDecodeFailed, kindProtocolDecode},
	{adsLib.CodeSymbolTypeCycle, kindProtocolDecode},

	// A bug in go-ads or in how this input calls it. The update channel and
	// the options are this input's own, and its configuration is validated
	// before go-ads sees it.
	{adsLib.CodeInternalInvariant, kindInternalBug},
	{adsLib.CodeInternalPanicRecovered, kindInternalBug},
	{adsLib.CodeFrameEncodeFailed, kindInternalBug},
	{adsLib.CodeSessionHandshakeUnbalanced, kindInternalBug},
	{adsLib.CodeSessionReconnectTakeover, kindInternalBug},
	{adsLib.CodeConfigInvalidArgument, kindInternalBug},
	{adsLib.CodeConfigOptionRejected, kindInternalBug},
	{adsLib.CodeCallbackSlow, kindInternalBug},
	{adsLib.CodeNotifChannelMismatch, kindInternalBug},
	{adsLib.CodeNotifChannelClosed, kindInternalBug},
	{adsLib.CodeNotifHandleAmbiguous, kindInternalBug},
	{adsLib.CodeNotifZeroHandle, kindInternalBug},
	{adsLib.CodeValueInvalidText, kindInternalBug},
	{adsLib.CodeValueJSONDefault, kindInternalBug},
	{adsLib.CodeValueMarshalFailed, kindInternalBug},
	// The symbol cache was reloaded during a subscribe. The symbol name is
	// fine, and the user cannot change anything to avoid this.
	{adsLib.CodeNotifSymbolVanished, kindInternalBug},

	// Close.
	{adsLib.CodeSessionCloseFailed, kindCloseFailed},
	{adsLib.CodeSessionCloseReleaseCut, kindCloseFailed},
	{adsLib.CodeSessionCloseTimeout, kindCloseFailed},

	// The connection. These come last: the error of a more specific fault
	// above often wraps one of them.
	{adsLib.CodeSessionReconnectFailed, kindReconnectFailing},
	{adsLib.CodeSessionReconnectExhausted, kindReconnectFailing},
	// An error with this code gets kindConnectionDropped, see errorKinds.
	{adsLib.CodeSessionDisconnected, kindSessionDisconnected},
	{adsLib.CodeSessionFlapping, kindSessionDisconnected},
	{adsLib.CodeRequestTimeout, kindReadTimeout},
	{adsLib.CodeNotifAddTransportFailed, kindConnectionDropped},
	{adsLib.CodeTCPDroppedEstablished, kindConnectionDropped},
	{adsLib.CodeTCPLinkSilent, kindConnectionDropped},
	{adsLib.CodeTCPReadFailed, kindConnectionDropped},
	{adsLib.CodeTCPWriteFailed, kindConnectionDropped},
	{adsLib.CodeTCPClosed, kindConnectionDropped},
	{adsLib.CodeSessionClosed, kindConnectionDropped},
	{adsLib.CodeSessionNotConnected, kindConnectionDropped},
}

// classifier gives every warning and error of this input its Kind. The
// errclass.Logger uses it for the errors this input logs, and for the records
// go-ads logs through Logger.Slog.
//
// The Kind is for logs only. Whether to retry, how long to back off and at
// which level to log are decided by isRouteFault, isTransportGone and
// isReadTimeout.
//
// The first matching rule wins. Errors this input creates itself carry their
// Kind (kindX.Errorf) and need no rule.
var classifier = ads.Classifier(classifierRules()...)

// classifierRules returns the rules of classifier, in order:
//  1. A router that does not answer is unreachable for a moment, not
//     misconfigured, whatever the record or error that carries it says.
//     go-ads keeps the first code an error gets, so a route registration that
//     failed because of it still has this code inside.
//  2. The code of a go-ads record, from codeKinds. go-ads puts the code in
//     the attribute "code" and leaves it out of the record's error, so the
//     record's own code decides.
//  3. Errors that a code does not tell apart, then the code of an error,
//     from codeKinds, then PLC return codes and deadlines.
func classifierRules() []errclass.Rule {
	rules := []errclass.Rule{errclass.ErrorIs(adsLib.CodeRouterUnresponsive, kindTargetUnreachable)}
	for _, ck := range codeKinds {
		rules = append(rules, errclass.AttrIs("code", string(ck.code), ck.kind))
	}
	// A connection that could not be opened, and a UDP discovery or route
	// registration that no device answered. go-ads gives both a code that
	// also stands for causes the user fixes in the configuration.
	rules = append(rules,
		errclass.ErrorMatches(isDialFailure, kindTargetUnreachable),
		errclass.ErrorMatches(isUDPUnanswered, kindTargetUnreachable),
	)
	for _, ck := range codeKinds {
		rules = append(rules, errclass.ErrorIs(ck.code, ck.errorKind()))
	}
	return append(rules,
		// The codes "by return code" (ads.read.item_failed and others) take
		// the Kind of the PLC's return code. errors.Is matches both an ADS
		// device error (ReturnCode) and a rejection by the AMS router, the
		// message router in front of the PLC (AMSError), that carry the same
		// code.
		errclass.ErrorIs(adsLib.ReturnCodeGlobalTargetPortNotFound, kindTargetPortNotFound),
		errclass.ErrorIs(adsLib.ReturnCodeDeviceSymbolNoFound, kindSymbolConfig),
		// A request deadline, or a TCP socket deadline on a live session.
		errclass.ErrorIs(context.DeadlineExceeded, kindReadTimeout),
		errclass.ErrorIs(os.ErrDeadlineExceeded, kindReadTimeout),
	)
}

// reasonKinds maps the go-ads Reason of a session event to its Kind. A Reason
// not listed here is logged as unclassified, so a new Reason shows up in
// Sentry and can get a row in the contract.
var reasonKinds = map[string]*errclass.Kind{
	string(adsLib.ReasonSymbolNotFound):  kindSymbolConfig,
	string(adsLib.ReasonSymbolNotActive): kindSymbolConfig,
	string(adsLib.ReasonHeartbeatSilent): kindHeartbeatObserveOnly,
}

// degradedError returns the error for a go-ads session event that stops
// delivery. It has the Kind of reason, if reasonKinds lists one.
func degradedError(reason string, detail string) error {
	const msg = "ADS session can no longer deliver (%s: %s); rebuilding it on the next read"
	if kind, ok := reasonKinds[reason]; ok {
		return kind.Errorf(msg, reason, detail)
	}
	return fmt.Errorf(msg, reason, detail)
}

// sessionCreateError wraps an error of adsLib.NewSession. Without a
// targetAMS, NewSession first discovers the target over UDP. A classified
// cause, such as an unanswered discovery, keeps its own Kind. Any other error
// means go-ads rejected options that config parsing already validated, which
// is a bug in that validation.
func sessionCreateError(err error) error {
	const msg = "creating the ADS session failed: %w"
	if classifier.Classify(err) != ads.Unclassified() {
		return fmt.Errorf(msg, err)
	}
	return kindSessionCreateFailed.Errorf(msg, err)
}

// isRouteFault reports whether a connect failed because the PLC would not
// serve this input's route. That is a configuration fault that a retry cannot
// fix. The connect then backs off on the longer route-fault ramp and logs an
// error.
func isRouteFault(err error) bool {
	// A router that does not answer, or a route registration that no device
	// answered, is unreachable for a moment, and there is nothing to correct.
	// Without this check, the long route-fault ramp would keep the bridge
	// down for minutes over an outage of a few seconds.
	if errors.Is(err, adsLib.CodeRouterUnresponsive) || isUDPUnanswered(err) {
		return false
	}
	return errors.Is(err, adsLib.CodeRouteNotServed) ||
		errors.Is(err, adsLib.CodeRouteActivationFailed) ||
		errors.Is(err, adsLib.CodeRouteRegisterFailed)
}

// isTransportGone reports whether the ADS transport went away mid-operation.
// The next connect or poll recovers from that.
func isTransportGone(err error) bool {
	return errors.Is(err, adsLib.CodeTCPClosed) ||
		errors.Is(err, adsLib.CodeTCPDroppedEstablished) ||
		errors.Is(err, adsLib.CodeSessionDisconnected) ||
		errors.Is(err, adsLib.CodeSessionClosed) ||
		errors.Is(err, adsLib.CodeSessionNotConnected)
}

// isReadTimeout reports whether a request or a TCP socket ran past its
// deadline: the PLC was reachable but did not reply within requestTimeout.
func isReadTimeout(err error) bool {
	return errors.Is(err, adsLib.CodeRequestTimeout) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded)
}

// isUDPUnanswered reports whether a UDP exchange timed out or was refused.
// ADS uses UDP port 48899 only for target discovery and route registration,
// both before a session exists. A timeout or a refusal there means no ADS
// device answered at that address.
func isUDPUnanswered(err error) bool {
	var opErr *net.OpError
	if !errors.As(err, &opErr) || !strings.HasPrefix(opErr.Net, "udp") {
		return false
	}
	return opErr.Timeout() || errors.Is(opErr, syscall.ECONNREFUSED)
}

// isDialFailure reports whether err is a TCP or UDP connection that could not
// be opened.
func isDialFailure(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}
