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

package faultopcua_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/gopcua/opcua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// The publish-loop spin, and the guard that keeps it from shipping silently
// (ENG-8812). OPC 10000-4 §5.14.5.1 expects a server to queue the Publish
// requests a client sends ("it is expected that the Publish requests are
// queued in the Server") and answer each when the subscription has something
// to announce. A server that does not queue them and answers every Publish
// the moment it arrives -- with a keep-alive, the shape §5.14.1.1(f) allows
// at any time -- turns the client's own publish loop into the only brake on
// the stream. gopcua v0.9.4 has none: it re-sends on every answer, so the
// loop spins at network speed, measured against this misbehavior at better
// than nine thousand requests a second -- a burned core per bridge,
// multiplied by every process that embeds the plugin. A server like that is
// not a hypothetical: it is the class of machine that motivated the arm, and
// the guard exists so a gopcua that spins against it cannot land in this
// repository unnoticed again.
//
// The fixture is the package's own server with AnswerPublishesAtOnce, which
// answers every Publish immediately with a keep-alive. The subscription
// monitors nothing, and that is the scenario's own choice rather than an
// omission: the arm is a service override that answers before the
// subscription machinery runs, so a monitored item would not change one
// answer on the wire -- every Publish would still be answered with a
// keep-alive at once -- and with nothing monitored no data can ever
// interrupt the stream either, so the only thing that can bound the
// client's request rate is the client itself. That is exactly the property
// under guard.
//
// The bound is the same one gopcua's own conformance row asserts
// (tests/reconnect/publishes_are_spaced_after_keepalive_answers_test.go in
// the gopcua checkout, under the conformance build tag): no more than
// maxPublishesPerInterval Publish requests per revised publishing interval.
// A client paced by a tenth of the interval sends about ten per interval
// and passes with twofold margin; gopcua v0.9.4 sends about a thousand per
// interval on this fixture and fails it fiftyfold, so the bound is
// flake-proof in both directions. Two liveness gates keep a silent client
// out of the passing arm, the way the row's do: a parked loop satisfies any
// ceiling by sending nothing, so the scenario declines a stream that was
// never live, and one that had stopped by the time the window closed.
//
// The subscription asks for 100ms, gopcua's DefaultSubscriptionInterval and
// the interval the plugin's input subscribes with (read_discover.go), so the
// bound is scored against the rate a real bridge runs at. The client is the
// package's own: AutoReconnect off, because the spin needs no reconnect and
// gopcua's reconnect monitor races its own Close (ENG-8156).
//
// The assertion is red on the repository's pinned gopcua v0.9.4, which is
// unpatched, so the spec ships Skip'd and CI stays green. The red is the
// evidence, so the assertion stays runnable: TEST_OPCUA_PUBLISH_SPIN_RED=1
// runs it and fails with the count, the way gopcua's conformance rows carry
// a knownBug constant that the fix commit deletes. The gopcua version bump
// that brings publish-loop pacing deletes the Skip, and from then on the
// guard fails the build if the spin ever comes back.

const (
	// publishingInterval is what the subscription asks for. The server
	// revises nothing (its floor is 1ms), so it is also the revised
	// publishing interval the bound derives from.
	publishingInterval = 100 * time.Millisecond

	// scoredWindow is how long the scenario watches the stream. It holds a
	// whole number of publishing intervals, because the bound is counted by
	// the interval.
	scoredWindow = 3 * time.Second

	// maxPublishesPerInterval is the most Publish requests the client may
	// send per revised publishing interval. A client paced by a tenth of
	// the interval sends about ten per interval and holds this with
	// margin; gopcua v0.9.4 sends about a thousand per interval on this
	// fixture. Any pacing of a twentieth of the interval or slower passes.
	maxPublishesPerInterval = 20
)

// A tripwire, not a check: all of it is constants, so a scoredWindow
// shortened below one publishing interval fails the build rather than a run.
const _ = uint64(scoredWindow - publishingInterval)

var _ = Describe("a server that answers every Publish at once", func() {
	It("is answered by a client that spaces its Publish requests", func() {
		if os.Getenv("TEST_OPCUA_PUBLISH_SPIN_RED") != "1" {
			Skip("ENG-8812: red on the pinned gopcua (v0.9.4) — the spin; activated by the gopcua version bump that adds publish-loop pacing")
		}

		// The arm before Start, so the handler it installs is the one the
		// server serves with. connectClient registers the teardown: the
		// server closes before the client, the order doc.go asks for.
		srv := faultopcua.New(GinkgoT())
		srv.AnswerPublishesAtOnce()
		Expect(srv.Start(context.Background())).To(Succeed())
		client := connectClient(srv)

		// The keep-alive stream needs a subscription and nothing on it.
		// notify stays empty for the whole spec -- a keep-alive carries no
		// NotificationData -- and a delivery on it would mean the fixture
		// stopped misbehaving, so its silence is part of the premise.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		notify := make(chan *opcua.PublishNotificationData, 16)
		sub, err := client.Subscribe(ctx, &opcua.SubscriptionParameters{Interval: publishingInterval}, notify)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			unsub, cancelUnsub := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelUnsub()
			_ = sub.Cancel(unsub)
		})

		// The bound derives from this interval, so pin that the server
		// really revised the subscription to the one the scenario asked
		// for. A server that revised it away would change what a
		// "per interval" means and the count with it.
		Expect(sub.RevisedPublishingInterval).To(Equal(publishingInterval),
			"the server revised the publishing interval, so the bound no longer scores the rate the scenario asked for")

		// Liveness gate: the stream the window scores has to be live. The
		// client's publish loop has one request outstanding at a time and
		// sends the next only once an answer came back, so a count that
		// grows by two after the subscription exists means at least one
		// keep-alive reached the client and the loop took it. Without this
		// gate a client that parked its loop before sending anything would
		// satisfy the bound by silence, and the window would measure no
		// stream at all.
		baseline := srv.PublishRequests()
		Eventually(srv.PublishRequests, "10s", "10ms").Should(BeNumerically(">=", baseline+2),
			"the client sent no second Publish after the subscription was created, so no keep-alive ever reached it and the stream the window scores was never live")

		// The scored window. PublishRequests counts every request before
		// the arm decides how to answer it, so the difference over the
		// window is the stream's own rate, whatever the server did with
		// the requests.
		start := srv.PublishRequests()
		time.Sleep(scoredWindow)
		atClose := srv.PublishRequests()
		published := atClose - start
		intervals := int(scoredWindow / publishingInterval)
		perInterval := published / intervals

		// The window's own liveness: the stream was still sending when the
		// window closed, so the count it produced measured a client that
		// was publishing. atClose froze the count; this gate reads past
		// it, so a stream that stopped before the close is declined rather
		// than scored.
		Eventually(srv.PublishRequests, "10s", "10ms").Should(BeNumerically(">", atClose),
			"the client's publish stream stopped before the scored window closed, so the window measured no live stream")

		// The guard itself: the client's own request rate, bounded by the
		// publishing interval it negotiated. Red today on the pinned
		// gopcua by three orders of magnitude; the bump that brings
		// publish-loop pacing deletes the Skip above and this becomes a
		// build failure the spin cannot ship past.
		bound := maxPublishesPerInterval * intervals
		GinkgoT().Logf("the client sent %d Publish requests in a %s window, about %d per revised publishing interval of %s, at or under the bound of %d per interval",
			published, scoredWindow, perInterval, publishingInterval, maxPublishesPerInterval)
		Expect(published).To(BeNumerically("<=", bound),
			fmt.Sprintf("the client sent %d Publish requests in a %s window, about %d per revised publishing interval of %s, above the bound of %d per interval, so the server's answer rate set the client's request rate",
				published, scoredWindow, perInterval, publishingInterval, maxPublishesPerInterval))
	})
})
