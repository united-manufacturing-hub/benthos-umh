// Copyright 2025 UMH Systems GmbH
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

package opcua_plugin

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gopcua/opcua"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// stateChangeLogInterval is how long the state watcher stays quiet after one
// log line. gopcua's reconnect machinery can report thousands of state
// changes per minute while it cycles against a broken server (ENG-8812), so
// every transition gets a metric but only the first per interval gets a log
// line; the rest are counted and named in the next one.
const stateChangeLogInterval = 10 * time.Second

// opcuaClientStateChangesTotal counts every connection state change the
// gopcua client reports. A connection that cycles against one server shows
// up here long before it shows up anywhere else: the plugin's own
// connection metrics stay clean, because gopcua repairs its channel and
// session internally without ever handing the error to the plugin.
var opcuaClientStateChangesTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "opcua_client_state_changes_total",
		Help: "Total number of gopcua client connection state changes by state. A fast-growing counter on a bridge whose own connection metrics look healthy means gopcua is silently tearing down and rebuilding its connection, which costs CPU and can be caused by a server that violates the OPC UA chunk sequence rule or refuses session setup.",
	},
	[]string{"state"},
)

// opcuaLog is the part of *service.Logger the state watcher uses. It exists
// so a test can capture the lines instead of sending them to the real
// logger.
type opcuaLog interface {
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
}

// clientStateWatcher reports gopcua's internal connection state changes.
//
// gopcua heals lost secure channels and sessions by itself, silently: a
// server that trips the client's sequence-number check or refuses a session
// step makes gopcua reconnect in a loop with no delay, at a full CPU core or
// more, while the plugin keeps reporting one healthy connection. The watcher
// is the tripwire for that: every transition lands in the
// opcua_client_state_changes_total metric, and transitions are logged
// rate-limited, so a cycling connection says so in the bridge's log instead
// of only in the container's CPU usage.
type clientStateWatcher struct {
	log opcuaLog

	// now is the clock the watcher reads. Tests replace it.
	now func() time.Time

	mu sync.Mutex
	// lastLogged is when the last transition was logged.
	lastLogged time.Time
	// suppressed counts transitions per state that were held back by the
	// rate limit and have not been named in a log line yet.
	suppressed map[opcua.ConnState]int
}

// newClientStateWatcher returns a watcher that reports through log.
func newClientStateWatcher(log opcuaLog) *clientStateWatcher {
	return &clientStateWatcher{
		log:        log,
		now:        time.Now,
		suppressed: map[opcua.ConnState]int{},
	}
}

// transition records one state change and reports it through the metric and
// the rate-limited log. It must not block: gopcua calls it from its monitor
// goroutine, and a blocked monitor stops reconnecting.
func (w *clientStateWatcher) transition(state opcua.ConnState) {
	opcuaClientStateChangesTotal.WithLabelValues(state.String()).Inc()

	w.mu.Lock()
	defer w.mu.Unlock()

	now := w.now()
	if w.lastLogged.IsZero() || now.Sub(w.lastLogged) >= stateChangeLogInterval {
		w.lastLogged = now
		w.log.Infof("OPC UA client connection state changed to %s%s", state.String(), w.drainSuppressedLocked())
		return
	}
	w.suppressed[state]++
}

// drainSuppressedLocked returns the summary of transitions held back since
// the last log line, and clears it. The caller must hold w.mu.
func (w *clientStateWatcher) drainSuppressedLocked() string {
	if len(w.suppressed) == 0 {
		return ""
	}
	total := 0
	parts := make([]string, 0, len(w.suppressed))
	for _, state := range slices.Sorted(maps.Keys(w.suppressed)) {
		n := w.suppressed[state]
		total += n
		parts = append(parts, state.String()+" x"+strconv.Itoa(n))
	}
	clear(w.suppressed)
	return " (" + strconv.Itoa(total) + " earlier changes in the last " +
		strconv.Itoa(int(stateChangeLogInterval/time.Second)) + "s were held back: " +
		strings.Join(parts, ", ") + ")"
}
