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
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

// PlcSymbol holds the configuration and resolved PLC metadata for a single symbol to read.
type PlcSymbol struct {
	Name      string
	MaxDelay  time.Duration
	CycleTime time.Duration

	// Resolved on connect (LoadSymbols) or first read; empty until then.
	DataType       string
	BaseType       string
	Size           uint32
	UnifiedAddress string
}

// AdsCommInput is the Beckhoff ADS Benthos input plugin: connection config
// plus the read requests used to fetch data from the PLC.
type AdsCommInput struct {
	TargetIP       string
	TargetAMS      string
	TargetPort     int
	RuntimePort    int
	HostAMS        string
	HostPort       int
	ReadType       string
	CycleTime      time.Duration
	MaxDelay       time.Duration
	IntervalTime   time.Duration
	RequestTimeout time.Duration

	// Passed through to go-ads; zero duration keeps its default.
	MaxReconnectInterval       time.Duration
	RouteActivationTimeout     time.Duration
	NotificationSilenceTimeout time.Duration
	HeartbeatRecovery          string

	client           Client
	Log              *errclass.Logger
	Symbols          []PlcSymbol
	symbolByName     map[string]*PlcSymbol // configured symbol name → *PlcSymbol, populated in initSymbolIndex (Connect)
	NotificationChan chan *Update
	TransmissionMode int

	// pendingInitial holds the initial notification samples captured during Connect's
	// readiness wait; flushed by the first read so the first value isn't lost.
	pendingInitial []*Update

	// warnedBatchFailures dedupes per-symbol batch-read warnings for one session.
	warnedBatchFailures map[string]bool

	// degradedReason is written by a go-ads goroutine and read by the Benthos read
	// goroutine, which consumes it and rebuilds. nil means healthy.
	degradedReason atomic.Pointer[string]

	// Connect gate. Benthos drives Connect and ReadBatch from one goroutine, so
	// these need no locking. Any successful connect clears all three.
	connectFailures int
	routeFaults     int
	nextAttempt     time.Time
	skipRouteUntil  time.Time

	LoadSymbols bool // download full symbol+datatype table on connect; required for struct/array symbols

	// Route registration; route registered when both Username and Password are set.
	Username string
	Password string
	HostIP   string // IP address the PLC uses to reach this client ("auto"/empty detects it)
}

// transmissionModeValue maps the transmissionMode config string to a plain int code;
// the go-ads adapter translates the code to adsLib.TransMode.
func transmissionModeValue(s string) int {
	switch s {
	case "serverOnChange":
		return 0
	case "serverCycle":
		return 1
	case "serverOnChange2":
		return 2
	case "serverCycle2":
		return 3
	default:
		return 0
	}
}

// NewAdsCommInput creates a new ADS input plugin from parsed Benthos
// configuration. A failure is returned with its error_kind and error_owner in
// the text, because Benthos logs it without fields. A configuration error
// without a more specific Kind gets kindInvalidConfig.
func NewAdsCommInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	in, err := newAdsCommInput(conf, mgr)
	if err != nil {
		if classifier.Classify(err) == ads.Unclassified() {
			err = kindInvalidConfig.Errorf("%w", err)
		}
		return nil, classifier.EnrichForLog(err)
	}
	return in, nil
}

func newAdsCommInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	targetAddress, err := conf.FieldString("targetAddress")
	if err != nil {
		return nil, err
	}

	targetAMS, err := conf.FieldString("targetAMS")
	if err != nil {
		return nil, err
	}

	targetIP, targetPort, err := parseTargetAddress(targetAddress)
	if err != nil {
		return nil, fmt.Errorf("targetAddress: %w", err)
	}
	// Empty is legal: go-ads then asks the PLC for its own NetID on connect.
	if targetAMS != "" {
		if err = validateAMSNetID(targetAMS); err != nil {
			return nil, kindInvalidTargetAMS.Errorf("targetAMS: %w", err)
		}
	}

	runtimePort, err := conf.FieldInt("runtimePort")
	if err != nil {
		return nil, err
	}
	if runtimePort < 0 || runtimePort > 65535 {
		return nil, fmt.Errorf("runtimePort %d out of range 0–65535", runtimePort)
	}

	hostAMS, err := conf.FieldString("hostAMS")
	if err != nil {
		return nil, err
	}

	if !isAuto(hostAMS) {
		if err = validateAMSNetID(hostAMS); err != nil {
			return nil, kindInvalidHostAMS.Errorf("hostAMS: %w", err)
		}
	}

	hostPort, err := conf.FieldInt("hostPort")
	if err != nil {
		return nil, err
	}
	if hostPort < 0 || hostPort > 65535 {
		return nil, fmt.Errorf("hostPort %d out of range 0–65535", hostPort)
	}

	readType, err := conf.FieldString("readType")
	if err != nil {
		return nil, err
	}

	maxDelay, err := conf.FieldDuration("maxDelay")
	if err != nil {
		return nil, err
	}

	cycleTime, err := conf.FieldDuration("cycleTime")
	if err != nil {
		return nil, err
	}

	unifiedAddress, err := conf.FieldStringList("unifiedAddress")
	if err != nil {
		return nil, err
	}

	if len(unifiedAddress) == 0 {
		return nil, kindSymbolConfig.Errorf("unifiedAddress is required")
	}

	intervalTime, err := conf.FieldDuration("intervalTime")
	if err != nil {
		return nil, err
	}
	requestTimeout, err := conf.FieldDuration("requestTimeout")
	if err != nil {
		return nil, err
	}

	maxReconnectInterval, err := durationField(conf, "maxReconnectInterval")
	if err != nil {
		return nil, err
	}
	routeActivationTimeout, err := durationField(conf, "routeActivationTimeout")
	if err != nil {
		return nil, err
	}
	notificationSilenceTimeout, err := durationField(conf, "notificationSilenceTimeout")
	if err != nil {
		return nil, err
	}

	heartbeatRecovery, err := conf.FieldString("heartbeatRecovery")
	if err != nil {
		return nil, err
	}
	switch heartbeatRecovery {
	case heartbeatRecoveryImmediate, heartbeatRecoveryConfirm, heartbeatRecoveryRebuild:
	default:
		return nil, fmt.Errorf("heartbeatRecovery %q is not supported (use %q, %q or %q)",
			heartbeatRecovery, heartbeatRecoveryImmediate, heartbeatRecoveryConfirm, heartbeatRecoveryRebuild)
	}

	transmissionModeStr, err := conf.FieldString("transmissionMode")
	if err != nil {
		return nil, err
	}
	transmissionMode := transmissionModeValue(transmissionModeStr)

	username, err := conf.FieldString("username")
	if err != nil {
		return nil, err
	}

	password, err := conf.FieldString("password")
	if err != nil {
		return nil, err
	}

	hostIP, err := conf.FieldString("hostIP")
	if err != nil {
		return nil, err
	}
	// "auto" or empty means detect on connect. A real address feeds both route
	// registration and the derived hostAMS below, neither of which re-checks it.
	if !isAuto(hostIP) {
		if err = validateIP(hostIP); err != nil {
			return nil, fmt.Errorf("hostIP: %w", err)
		}
	}

	loadSymbols, err := conf.FieldBool("loadSymbols")
	if err != nil {
		return nil, err
	}

	// Only a real hostIP can seed the NetID; otherwise hostAMS stays as the caller
	// left it and go-ads derives from the TCP source IP at connect.
	if isAuto(hostAMS) && !isAuto(hostIP) {
		hostAMS = hostIP + ".1.1"
	}

	log := errclass.NewLogger(mgr, classifier)
	symbolList, symbolErrs := CreateSymbolList(unifiedAddress, cycleTime, maxDelay)
	for _, err := range symbolErrs {
		log.Warn(fmt.Errorf("symbol configuration: %w", err))
	}

	m := &AdsCommInput{
		TargetIP:       targetIP,
		TargetAMS:      targetAMS,
		TargetPort:     targetPort,
		RuntimePort:    runtimePort,
		HostAMS:        hostAMS,
		HostPort:       hostPort,
		ReadType:       readType,
		MaxDelay:       maxDelay,
		CycleTime:      cycleTime,
		Symbols:        symbolList,
		Log:            log,
		IntervalTime:   intervalTime,
		RequestTimeout: requestTimeout,

		MaxReconnectInterval:       maxReconnectInterval,
		RouteActivationTimeout:     routeActivationTimeout,
		NotificationSilenceTimeout: notificationSilenceTimeout,
		HeartbeatRecovery:          heartbeatRecovery,

		NotificationChan: make(chan *Update, notificationBuffer),
		TransmissionMode: transmissionMode,
		LoadSymbols:      loadSymbols,
		Username:         username,
		Password:         password,
		HostIP:           hostIP,
	}

	return service.AutoRetryNacksBatched(m), nil
}

func init() {
	err := service.RegisterBatchInput(
		"ads", adsConf,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			return NewAdsCommInput(conf, mgr)
		})
	if err != nil {
		panic(err)
	}
}

// sessionConfig builds the library-agnostic connection spec passed to the
// go-ads adapter.
func (a *AdsCommInput) sessionConfig() SessionConfig {
	return SessionConfig{
		TargetIP:       a.TargetIP,
		TargetAMS:      a.TargetAMS,
		HostIP:         a.HostIP,
		HostAMS:        a.HostAMS,
		TargetPort:     a.TargetPort,
		RuntimePort:    a.RuntimePort,
		HostPort:       a.HostPort,
		Username:       a.Username,
		Password:       a.Password,
		RequestTimeout: a.RequestTimeout,

		MaxReconnectInterval:       a.MaxReconnectInterval,
		RouteActivationTimeout:     a.RouteActivationTimeout,
		NotificationSilenceTimeout: a.NotificationSilenceTimeout,
		HeartbeatRecovery:          a.HeartbeatRecovery,
		SkipRouteRegistration:      time.Now().Before(a.skipRouteUntil),
		OnSessionEvent:             a.onSessionEvent,
	}
}

// onSessionEvent records conditions the library reports but will not repair.
// Only stores and logs: closing the session here would deadlock its watcher.
func (a *AdsCommInput) onSessionEvent(event SessionEvent, reason string) {
	switch event {
	case SessionEventSubscriptionsDead:
		a.markDegraded(reason, "notification delivery stopped and the library is not re-subscribing (heartbeatRecovery: rebuild)")
	case SessionEventSymbolReloadGaveUp:
		a.markDegraded(reason, "the library gave up reloading symbols after a PLC online change, so the handles may address symbols that have moved")
	case SessionEventOther:
		// Handled inside the library — a symbol-version reload it is already
		// driving. Worth a line for correlation, not a restart.
		a.Log.Debugf("ADS session reported a condition the library handles itself: %s", reason)
	default:
		// A SessionEvent added to client.go without a case here. Logged rather
		// than degraded: an unknown severity is not grounds for a rebuild.
		a.Log.Warn(kindInternalBug.Errorf("ADS session reported event %d (%s), which this input does not handle; treating it as informational", event, reason))
	}
}

// markDegraded flags the session for rebuild. First writer wins: that is the
// reason that caused it.
//
// Error, not Warn: both callers are the library reporting that it has given up,
// so no data is read until the rebuild lands and a notification session loses
// the samples in that window. The CompareAndSwap keeps it to one line.
func (a *AdsCommInput) markDegraded(reason string, detail string) {
	if a.degradedReason.CompareAndSwap(nil, &reason) {
		a.Log.Error(degradedError(reason, detail))
	}
}

// rebuildIfDegraded closes a flagged session and reports it disconnected, which
// is what makes Benthos call Connect again.
func (a *AdsCommInput) rebuildIfDegraded() error {
	reason := a.degradedReason.Swap(nil)
	if reason == nil {
		return nil
	}
	a.Log.Infof("Closing the ADS session for a rebuild: %s", *reason)
	a.closeHandler()
	return service.ErrNotConnected
}

// shuttingDown reports whether Benthos is stopping the pipeline. Operations
// aborted then are expected, so they are logged at debug rather than as faults.
func shuttingDown(ctx context.Context) bool { return ctx.Err() != nil }

// connectHint names the likely cause: a failed dial, one of go-ads' refusal
// verdicts, or a session the PLC rejected at the AMS layer.
func connectHint(err error) string {
	if isDialFailure(err) {
		return "the PLC did not accept a TCP connection - check targetAddress, that the PLC is powered and reachable, and that no firewall blocks the ADS port"
	}
	switch connectDropKind(err) {
	case dropUnknown: // falls through to the AMS-layer hint below
	case dropRouteNotServed:
		return "the PLC accepted the TCP connection but closed it without serving a single AMS frame - the route is not authorizing this client: check that username/password are valid, that hostIP is the address the PLC sees (set it explicitly behind NAT or a VPN), and that the route is not held by another client on the same host"
	case dropEstablished:
		return "the PLC dropped a connection that was already carrying AMS frames - this is a transport or device-side reset, not a configuration error: check the network path (VPN or subnet router flaps), and whether another client is evicting this one, since a Beckhoff AMS router serves one TCP connection per host and closes the older"
	case dropRouteSilent:
		return "the PLC accepted the TCP connection but answered no ADS request - a stale or duplicate route entry for this client's AMS NetID, or another client using the same IP, can hold the PLC's router in this state: check the PLC's route table and that hostIP is the address the PLC sees"
	}
	return "the PLC accepted the TCP connection then rejected the ADS session - check that targetAMS matches the PLC's own AMS NetID, that username/password are valid for route registration, and that runtimePort addresses a running runtime (851 on TwinCAT 3, 801 on TwinCAT 2)"
}

// connParams names the connection parameters as configured, verbatim; go-ads
// separately logs what "auto" resolved to.
func (a *AdsCommInput) connParams() string {
	hostPort := strconv.Itoa(a.HostPort)
	if a.HostPort == 0 {
		hostPort = "random"
	}
	return fmt.Sprintf("targetAddress=%s targetAMS=%s runtimePort=%d hostAMS=%s hostPort=%s hostIP=%s",
		net.JoinHostPort(a.TargetIP, strconv.Itoa(a.TargetPort)), a.TargetAMS, a.RuntimePort, a.HostAMS, hostPort, a.HostIP)
}

// Connect establishes the ADS session, resolves symbol metadata, and (depending
// on config) loads the full symbol table and registers notifications. A failure
// is returned with its error_kind and error_owner in the text, because Benthos
// core logs it again as "Failed to connect to ads: ..." with no fields.
func (a *AdsCommInput) Connect(ctx context.Context) error {
	return classifier.EnrichForLog(a.initConnect(ctx))
}

func (a *AdsCommInput) initConnect(ctx context.Context) error {
	if a.client != nil {
		return nil
	}
	if err := a.awaitRetryWindow(ctx); err != nil {
		return err
	}

	c, err := newGoADSClient(ctx, a.sessionConfig(), a.Log)
	if err != nil {
		return err
	}
	// A flag left from the replaced session would tear this one down on first read.
	a.degradedReason.Store(nil)
	a.client = c

	if err = a.finishConnect(ctx); err != nil {
		a.client.Close()
		a.client = nil
		if shuttingDown(ctx) {
			a.Log.Debugf("Connect aborted during shutdown: %v", err)
			return err
		}
		a.logConnectFailure(err)
		a.noteConnectFailure(err)
		return err
	}
	a.noteConnectSuccess()
	return nil
}

// awaitRetryWindow blocks until the gate set by the previous failure expires.
// It sleeps rather than returning early because Benthos calls Connect again as
// soon as it returns, so a fast return would spin instead of backing off.
func (a *AdsCommInput) awaitRetryWindow(ctx context.Context) error {
	wait := time.Until(a.nextAttempt)
	if wait <= 0 {
		return nil
	}
	a.Log.Infof("Waiting %s before the next connect attempt after %d failures", wait.Round(time.Second), a.connectFailures)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(wait):
		return nil
	}
}

// noteConnectFailure schedules the next attempt. A route the PLC will not serve
// backs off on its own, much longer ramp: retrying cannot fix it, and every
// attempt costs the PLC a route registration and a socket.
func (a *AdsCommInput) noteConnectFailure(err error) {
	a.connectFailures++
	first, ceiling := connectRetryFirst, connectRetryMax
	if isRouteFault(err) {
		a.routeFaults++
		first, ceiling = routeFaultRetryFirst, routeFaultRetryMax
		if a.routeFaults >= routeSkipAfter && a.skipRouteUntil.Before(time.Now()) {
			a.skipRouteUntil = time.Now().Add(routeSkipWindow)
			a.Log.Warn(kindRouteFault.Errorf("not asking the PLC to register a route for the next %s, after %d route faults; set hostIP to the address the PLC sees (behind a NATing VPN gateway that is the gateway's own LAN address)", routeSkipWindow, a.routeFaults))
		}
	} else {
		a.routeFaults = 0
	}
	a.nextAttempt = time.Now().Add(backoffFor(first, ceiling, a.connectFailures))
}

// noteConnectSuccess reopens the gate: a working connect is indistinguishable
// from a fixed network, so nothing is carried over.
func (a *AdsCommInput) noteConnectSuccess() {
	a.connectFailures = 0
	a.routeFaults = 0
	a.nextAttempt = time.Time{}
	a.skipRouteUntil = time.Time{}
}

// backoffFor doubles first up to ceiling for the nth consecutive failure.
func backoffFor(first time.Duration, ceiling time.Duration, n int) time.Duration {
	d := first
	for i := 1; i < n && d < ceiling; i++ {
		d *= 2
	}
	return min(d, ceiling)
}

// finishConnect drives connect → symbol resolution → (optional) symbol table
// load → (optional) notification setup; split out so Connect can clean up a.client on failure.
func (a *AdsCommInput) finishConnect(ctx context.Context) error {
	// A symbol that fails again in the new session is warned about again.
	a.warnedBatchFailures = nil
	a.Log.Infof("Connecting to PLC (%s)", a.connParams())
	if err := a.client.Connect(ctx); err != nil {
		return fmt.Errorf("connecting to PLC (%s): %w", a.connParams(), err)
	}
	a.Log.Info("Connected to PLC")
	// Before the index: resolving a user-defined type to its primitive needs the
	// datatype table, and an unresolved BaseType is never retried afterwards.
	if a.LoadSymbols {
		if err := a.loadSymbolTable(ctx); err != nil {
			return fmt.Errorf("loading the symbol and datatype table: %w", err)
		}
	}
	a.initSymbolIndex(ctx)
	if a.ReadType == "notification" {
		if err := a.setupNotifications(ctx); err != nil {
			return err
		}
	}
	return nil
}

// logConnectFailure logs a failed connect. Connect returns the error with the
// same error_kind, so this line and the line Benthos logs for it agree. A
// dropped transport recovers on the next Connect, so it is a warning. A
// rejected session does not recover, so it is an error.
func (a *AdsCommInput) logConnectFailure(err error) {
	switch {
	case isRouteFault(err):
		// Before isTransportGone: route activation wraps the probe's
		// closed transport, so a route the PLC will not serve would otherwise
		// be logged as a short drop.
		a.Log.Error(fmt.Errorf("%w; hint: %s", err, routeFaultHint))
	case isTransportGone(err):
		// No hint: connectHint's fallback diagnoses a rejected session.
		a.Log.Warn(fmt.Errorf("%w; the PLC dropped the connection, the next connect attempt retries", err))
	default:
		a.Log.Error(fmt.Errorf("%w; hint: %s", err, connectHint(err)))
	}
}

// ReadBatch dispatches to the notification or pull read path per ReadType.
func (a *AdsCommInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	a.Log.Debugf("ReadBatch called")
	if err := a.rebuildIfDegraded(); err != nil {
		return nil, nil, err
	}
	if a.ReadType == "notification" {
		return a.ReadBatchNotification(ctx)
	}
	return a.ReadBatchPull(ctx)
}

func (a *AdsCommInput) Close(_ context.Context) error {
	if a.client == nil {
		return nil
	}
	a.Log.Debugf("Closing connection to PLC (%s, readType=%s, %d symbols)", a.connParams(), a.ReadType, len(a.Symbols))

	err := a.client.Close()
	a.client = nil
	if err != nil {
		a.Log.Error(kindCloseFailed.Errorf("closing connection to PLC (%s) failed: %w", a.connParams(), err))
		return err
	}
	a.Log.Debug("Closed connection to PLC")
	return nil
}
