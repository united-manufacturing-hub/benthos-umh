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
	"testing"
	"time"

	"github.com/gopcua/opcua"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// TestDiscovery_NamesTheProxy pins that discovery sends a client to the
// proxy. A client that asks for the endpoints before it connects, as the
// OPC UA input does, connects to the URL it is given, and a URL naming the
// server's own listener would take it around the proxy, where no session
// drop can reach it.
func TestDiscovery_NamesTheProxy(t *testing.T) {
	srv := faultopcua.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	eps, err := opcua.GetEndpoints(ctx, srv.Endpoint())
	if err != nil {
		t.Fatalf("get endpoints: %v", err)
	}
	if len(eps) == 0 {
		t.Fatalf("asking %s for its endpoints answered none, so a client that discovers before it connects cannot connect", srv.Endpoint())
	}
	for _, ep := range eps {
		if ep.EndpointURL != srv.Endpoint() {
			t.Errorf("an endpoint names %s, want the proxy's %s", ep.EndpointURL, srv.Endpoint())
		}
		if ep.Server == nil || len(ep.Server.DiscoveryURLs) != 1 || ep.Server.DiscoveryURLs[0] != srv.Endpoint() {
			t.Errorf("an endpoint's server is discovered at %v, want only the proxy's %s", ep.Server, srv.Endpoint())
		}
	}

	servers, err := opcua.FindServers(ctx, srv.Endpoint())
	if err != nil {
		t.Fatalf("find servers: %v", err)
	}
	if len(servers) != 1 || len(servers[0].DiscoveryURLs) != 1 || servers[0].DiscoveryURLs[0] != srv.Endpoint() {
		t.Errorf("FindServers answered %v, want one server discovered at the proxy's %s", servers, srv.Endpoint())
	}
}
