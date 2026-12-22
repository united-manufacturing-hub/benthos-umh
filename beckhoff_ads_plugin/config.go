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
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

var adsConf = service.NewConfigSpec().
	Summary("Creates an input that reads data from Beckhoff PLCs using ADS protocol.").
	Description("This input plugin enables Benthos to read data directly from Beckhoff PLCs using the ADS protocol. " +
		"Configure the plugin by specifying the PLC's IP address, runtime port, target AMS net ID, and symbols to read.").
	Field(service.NewStringField("targetAddress").Description("IP address (and optional port) of the PLC's ADS gateway, as 'ip' or 'ip:port'. Port defaults to 48898.").Examples("192.168.1.100", "192.168.1.100:48898")).
	Field(service.NewStringField("targetAMS").Description("AMS net ID of the target PLC runtime (e.g. '5.66.133.203.1.1'). Leave empty to ask the PLC for its own NetID on connect. When set, it is checked against what the PLC reports and a mismatch is logged as a warning — not an error, because pointing at a router whose target sits behind it is legitimate.").Default("").Examples("", "5.66.133.203.1.1")).
	Field(service.NewIntField("runtimePort").Description("ADS runtime port. TwinCAT 3: 851, TwinCAT 2: 801.").Default(851).Advanced().Examples(851, 801)).
	Field(service.NewStringField("hostAMS").Description("Host AMS net ID sent in ADS requests. 'auto' (or empty) derives it from hostIP when that is set, otherwise from the outbound TCP source IP.").Default("auto").Advanced().Examples("auto", "192.168.1.50.1.1")).
	Field(service.NewIntField("hostPort").Description("AMS source port in protocol headers. 0 uses a random port per session (recommended). Set fixed only in firewalled environments.").Default(0).Advanced().Examples(0, 10500)).
	Field(service.NewStringField("hostIP").Description("IP address the PLC uses to reach this client; it must be the address the PLC sees, which behind NAT is not this client's own. 'auto' (or empty) detects it at connect time. Required in Docker bridge networking. When hostAMS is auto, the Host AMS NetID is derived as hostIP+.1.1.").Default("auto").Advanced().Examples("auto", "192.168.1.50")).
	Field(service.NewStringField("username").Description("PLC username for automatic route registration. Both username and password must be set to activate. Requires UDP 48899.").Default("").Advanced().Examples("Administrator")).
	Field(service.NewStringField("password").Description("PLC password for automatic route registration.").Default("").Advanced().Secret().Examples("1")).
	Field(service.NewStringEnumField("readType", "notification", "interval").Description("Read type. notification = PLC pushes on change; interval = plugin polls at intervalTime.").Default("notification").Advanced().Examples("notification", "interval")).
	Field(service.NewStringEnumField("transmissionMode", "serverOnChange", "serverCycle", "serverOnChange2", "serverCycle2").Description("Notification transmission mode (notification readType only). serverOnChange2/serverCycle2 run the check in a PLC task: a PROGRAM's variable in the task that owns it, a global variable in the task whose cycle equals cycleTime. A symbol with no owning task and no task at cycleTime, or a cycleTime of 0, falls back to serverOnChange/serverCycle with a warning.").Default("serverOnChange").Advanced().Examples("serverOnChange", "serverCycle", "serverOnChange2", "serverCycle2")).
	Field(service.NewDurationField("cycleTime").Description("How often the PLC checks the symbol for changes and delivers notifications. Lower = more responsive but more PLC CPU.").Default("100ms").Advanced().Examples("100ms", "10ms", "500ms", "1s")).
	Field(service.NewDurationField("maxDelay").Description("Maximum time the PLC batches notifications before sending. All changes are delivered; this controls delivery latency vs network efficiency.").Default("100ms").Advanced().Examples("100ms", "0s", "500ms")).
	Field(service.NewDurationField("intervalTime").Description("Poll interval for readType interval.").Default("1s").Advanced().Examples("1s", "500ms")).
	Field(service.NewDurationField("requestTimeout").Description("Timeout for individual ADS requests.").Default("5s").Advanced().Examples("5s", "10s")).
	Field(service.NewDurationField("maxReconnectInterval").Description("Upper bound on the reconnect backoff, and on the cooldown applied to a connection that keeps flapping. The default protects the PLC's socket table, since every reconnect costs it an accepted socket; lower it for a device that resets on a timer anyway and where the samples matter more than the sockets. 0 keeps the library default.").Default("30s").Advanced().Examples("30s", "5s")).
	Field(service.NewDurationField("routeActivationTimeout").Description("How long to wait, after registering a route, for the PLC's AMS router to actually start serving it. The router acknowledges the registration before the entry is necessarily live, and until it is, requests are dropped with no reply. Raise it for a PLC or router under heavy load. 0 keeps the library default.").Default("10s").Advanced().Examples("10s", "30s")).
	Field(service.NewDurationField("notificationSilenceTimeout").Description("How long the PLC may deliver no notification at all before the subscriptions are treated as dead and re-registered. A runtime restart or CONFIG toggle stops delivery without dropping the connection, so silence is the only signal. 0 keeps the library default.").Default("10s").Advanced().Examples("10s", "30s")).
	Field(service.NewStringEnumField("heartbeatRecovery", "immediate", "confirm", "rebuild").Description("What to do when notification delivery goes silent. immediate re-subscribes at once. confirm waits for a second consecutive silent window first, which doubles the time to notice a genuinely dead subscription but avoids deleting and re-adding every handle over one late beat — worth it on a PLC that stalls under load. rebuild does not re-subscribe at all: it drops the session and reconnects from scratch, which is cheaper than a per-handle churn against a PLC that ignores both the delete and the add.").Default("immediate").Advanced().Examples("immediate", "confirm", "rebuild")).
	Field(service.NewBoolField("loadSymbols").Description("Download the full symbol and datatype table from the PLC on connect. Required for struct and array symbols. May cause brief real-time jitter on the PLC during initial connection; use with care on large programs.").Default(false).Advanced().Examples(true, false)).
	Field(service.NewStringListField("unifiedAddress").Description("Symbols to read, in unified address form. Format: 'name' or 'name:maxDelay=100ms:cycleTime=100ms'. " +
		"TwinCAT 3 qualifies globals with the Global Variable List name and program variables with the POU name: " +
		"'GVL.counter', 'GVL_ProcessData.nCounter:cycleTime=10ms', 'MAIN.myVar'. " +
		"TwinCAT 2 has one flat global namespace reached by a leading dot, while program variables keep the POU name: " +
		"'.globalVar:maxDelay=0s:cycleTime=50ms', 'MAIN.myVar'."))

// durationField rejects a negative duration. go-ads reads <= 0 as "keep the
// default", so a negative would be accepted and then do nothing.
func durationField(conf *service.ParsedConfig, name string) (time.Duration, error) {
	d, err := conf.FieldDuration(name)
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, fmt.Errorf("%s must not be negative (got %s); use 0 to keep the default", name, d)
	}
	return d, nil
}

// isAuto reports whether a field asks to be worked out at connect time. Both
// spellings are accepted so hostAMS and hostIP read the same way.
func isAuto(s string) bool { return s == "" || s == "auto" }

// validateIP checks that s is a valid IPv4 address. Is4 also rejects the
// IPv4-mapped IPv6 form (::ffff:192.168.1.1), which the PLC cannot route.
func validateIP(s string) error {
	addr, err := netip.ParseAddr(s)
	if err != nil || !addr.Is4() {
		return fmt.Errorf("%q is not a valid IPv4 address", s)
	}
	return nil
}

// parseTargetAddress splits targetAddress into an IPv4 host and port. A bare
// IP (no ":port") defaults to defaultTargetPort.
func parseTargetAddress(s string) (string, int, error) {
	host, portStr, splitErr := net.SplitHostPort(s)
	if splitErr != nil {
		host, portStr = s, strconv.Itoa(defaultTargetPort)
	}
	if err := validateIP(host); err != nil {
		return "", 0, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return "", 0, fmt.Errorf("port %q out of range 0–65535", portStr)
	}
	return host, port, nil
}

// parseSymbolDuration parses a per-symbol timing override.
// Bare integers are treated as milliseconds for backward compatibility; otherwise time.ParseDuration is used.
func parseSymbolDuration(raw string) (time.Duration, error) {
	if v, err := strconv.Atoi(raw); err == nil {
		return time.Duration(v) * time.Millisecond, nil
	}
	return time.ParseDuration(raw)
}

// validateAMSNetID checks that s is a valid AMS NetID: 6 dot-separated octets.
// Beckhoff specifies 1–255 for the trailing suffix (conventionally .1.1).
func validateAMSNetID(s string) error {
	parts := strings.Split(s, ".")
	if len(parts) != 6 {
		return fmt.Errorf("%q must have 6 dot-separated octets (e.g. 192.168.1.100.1.1)", s)
	}
	ipPart, suffix := strings.Join(parts[:4], "."), parts[4:]

	if err := validateIP(ipPart); err != nil {
		return fmt.Errorf("%q: first four octets %q are not a valid IPv4 address", s, ipPart)
	}
	for _, octet := range suffix {
		v, err := strconv.ParseUint(octet, 10, 8)
		if err != nil || v == 0 {
			return fmt.Errorf("%q contains invalid octet %q (must be 1–255)", s, octet)
		}
	}
	return nil
}

// parseSymbolOptions applies keyed options ("key=value") onto sym; fullSpec names
// the offender in the errors. Keyed only: "name:0s:10ms" hid which slot was which.
func parseSymbolOptions(opts []string, fullSpec string, sym *PlcSymbol) []error {
	targets := map[string]*time.Duration{
		"maxDelay":  &sym.MaxDelay,
		"cycleTime": &sym.CycleTime,
	}

	var errs []error
	for _, opt := range opts {
		key, value, ok := strings.Cut(opt, "=")
		if !ok {
			errs = append(errs, kindSymbolConfig.Errorf("symbol %q: ignoring option %q (use maxDelay=100ms or cycleTime=10ms)", fullSpec, opt))
			continue
		}
		target, ok := targets[key]
		if !ok {
			errs = append(errs, kindSymbolConfig.Errorf("symbol %q: ignoring unknown option %q (supported: maxDelay, cycleTime)", fullSpec, key))
			continue
		}
		d, err := parseSymbolDuration(value)
		if err != nil {
			errs = append(errs, kindSymbolConfig.Errorf("symbol %q: ignoring invalid %s value %q (using default): %w", fullSpec, key, value, err))
			continue
		}
		*target = d
	}
	return errs
}

// CreateSymbolList parses a list of symbol strings ("name[:opt...]") into
// PlcSymbol structs. The second return value holds one error per malformed
// option (nil if all are valid); an option that fails to parse keeps its
// default, so the errors are warnings, not a reason to fail.
func CreateSymbolList(s []string, defaultCycleTime time.Duration, defaultMaxDelay time.Duration) ([]PlcSymbol, []error) {
	var (
		result []PlcSymbol
		errs   []error
	)
	for _, symbol := range s {
		parts := strings.Split(symbol, ":")
		plcSym := PlcSymbol{
			// Name is what reaches the PLC; UnifiedAddress keeps the entry as
			// configured, options included, for ads_unified_address.
			Name:           parts[0],
			UnifiedAddress: symbol,
			MaxDelay:       defaultMaxDelay,
			CycleTime:      defaultCycleTime,
		}
		errs = append(errs, parseSymbolOptions(parts[1:], symbol, &plcSym)...)
		result = append(result, plcSym)
	}
	return result, errs
}
