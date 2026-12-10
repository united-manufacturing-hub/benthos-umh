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

package faultopcua

import (
	"github.com/gopcua/opcua/ua"
	"github.com/gopcua/opcua/uasc"
)

// AnswerPublishesAtOnce makes the server answer every Publish request
// immediately with a keep-alive, instead of holding it until the
// subscription has something to send. It is the server that does not queue
// Publish requests, OPC 10000-4 §5.14.5.1's "it is expected that the Publish
// requests are queued in the Server" made a lie: every answer goes out the
// moment the request comes in, carrying Good and no NotificationData, the
// keep-alive shape of §5.14.1.1(f) with the subscription the server holds. A
// client that re-sends on every answer -- gopcua v0.9.4 does -- spins this
// stream at network speed, a burned core per bridge, which is what the
// spec that uses this arm guards against.
//
// The arm is one deviation and nothing else: an honest server sends the
// same keep-alive, only after holding the request for a publishing
// interval with nothing to announce (server/subscription_service.go,
// Subscription.keepalive, v0.9.4). It can be called before Start or after:
// it applies to every Publish answered after the call, so a scenario can
// also flip a live server misbehaving mid-run. Calls after Close arm
// nothing, because no request arrives to answer.
//
// The arm is a service override, not a node Behavior, and that is why the
// "Hooks do not reach subscription values" rule in doc.go does not bend
// here. This handler runs where the Publish service would, above the
// nodes: no Behavior is consulted, so the misbehavior is the whole
// server's rather than one node's, and a monitored item on an armed server
// is still read honestly from its node -- the value simply never reaches
// the client, because every request is answered before the subscription
// machinery runs. A scenario about a client that subscribes to a misbehaving
// node still wants the node's stored value changed; a scenario about this
// arm wants the subscription left with nothing monitored, so the wire
// carries keep-alives alone and no data path can mask the rate.
func (s *Server) AnswerPublishesAtOnce() {
	s.publishAtOnce.Store(true)
}

// PublishRequests reports how many Publish requests have reached the
// server, hooked or not, parked or answered at once. It is the witness
// beside AnswerPublishesAtOnce the way Writes is the witness beside a Write
// hook: the count says the requests arrived, not what the server did with
// them, so a scenario reads it live to watch a stream flow and to say a
// client that sent nothing proved nothing.
func (s *Server) PublishRequests() int {
	return int(s.publishes.Load())
}

// servePublish is the server's Publish service handler, registered in New
// before Start so gopcua's own never takes the slot. It counts every
// request before deciding how to answer -- the count is the witness, and a
// branch that never runs would still leave it honest -- and then answers
// through the arm: parked on the honest server, a keep-alive at once on an
// armed one.
func (s *Server) servePublish(sc *uasc.SecureChannel, r ua.Request, reqID uint32) (ua.Response, error) {
	s.publishes.Add(1)
	if !s.publishAtOnce.Load() {
		// gopcua's own handler, which parks the request in the session
		// and has the subscription answer it from its own goroutine once
		// data or a keep-alive is due. SubscriptionService is built by
		// initHandlers inside Start, before the listener opens, so it is
		// never nil where a request can reach it.
		return s.srv.SubscriptionService.Publish(sc, r, reqID)
	}
	req, ok := r.(*ua.PublishRequest)
	if !ok {
		return nil, ua.StatusBadRequestTypeInvalid
	}
	return &ua.PublishResponse{
		ResponseHeader: responseHeader(req.RequestHeader.RequestHandle, ua.StatusOK),
		// A real server names the subscription a dequeued Publish
		// answered (§5.14.5); 0 is the answer of a server with none yet.
		SubscriptionID:           s.keepaliveSubscriptionID(),
		MoreNotifications:        false,
		NotificationMessage:      &ua.NotificationMessage{NotificationData: []*ua.ExtensionObject{}},
		AvailableSequenceNumbers: []uint32{},
		Results:                  []ua.StatusCode{},
		DiagnosticInfos:          []*ua.DiagnosticInfo{},
	}, nil
}

// keepaliveSubscriptionID is the subscription the immediate keep-alive
// names: the lowest live one, or none while the client has not subscribed.
// §5.14.5 has the server pick which of its subscriptions a Publish
// answers, so any one of them is a real server's answer; the lowest keeps
// the answer deterministic, so two runs of one scenario say the same thing.
func (s *Server) keepaliveSubscriptionID() uint32 {
	svc := s.srv.SubscriptionService
	if svc == nil {
		return 0
	}
	svc.Mu.Lock()
	defer svc.Mu.Unlock()
	var lowest uint32
	for sub := range svc.Subs {
		if lowest == 0 || sub < lowest {
			lowest = sub
		}
	}
	return lowest
}
