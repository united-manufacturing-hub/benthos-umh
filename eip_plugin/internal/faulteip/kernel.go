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

package faulteip

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// ErrNoKernelWitness is returned by [Server.ClientSockets] where the kernel's
// socket table cannot be read, which is anywhere but Linux.
var ErrNoKernelWitness = errors.New("faulteip: the kernel socket table is only read on Linux")

// TCP states in /proc/net/tcp, from include/net/tcp_states.h. A socket in one
// of these has not been closed by its owner: ESTABLISHED and SYN_SENT are open,
// and CLOSE_WAIT means the peer closed and the owner has not.
var heldStates = map[string]bool{
	"01": true, // ESTABLISHED
	"02": true, // SYN_SENT
	"08": true, // CLOSE_WAIT
}

// ClientSockets returns the number of client sockets, of the connections
// this server accepted, that the client has not closed, as the kernel sees
// them. It is a second witness beside [TCPConnection.ClosedByClient],
// independent of the server: it also sees a socket the server dropped while
// the client still holds its end. A client that closed every socket it opened counts 0.
//
// ClientSockets reads /proc/net/tcp, so it sees only IPv4 sockets in this
// network namespace, and it returns [ErrNoKernelWitness] off Linux. A row
// counts when its remote port is the server's and its local port is the
// client port of a connection this server accepted, so a stale socket left by
// another test on a reused port is not counted.
func (s *Server) ClientSockets() (int, error) {
	if runtime.GOOS != "linux" || s.noKernelWitness.Load() {
		return 0, ErrNoKernelWitness
	}

	f, err := os.Open("/proc/net/tcp")
	if err != nil {
		return 0, fmt.Errorf("faulteip: %w", err)
	}
	defer f.Close()

	clientPorts := map[uint]bool{}
	for _, c := range s.TCPConnections() {
		clientPorts[uint(c.socket.RemoteAddr().(*net.TCPAddr).Port)] = true
	}

	return countHeld(bufio.NewScanner(f), s.Port(), clientPorts)
}

// countHeld counts the rows of a /proc/net/tcp table whose remote port is port,
// whose local port is in clientPorts, and whose state is held. Only the
// client's end has the server's port as its remote port; the server's ends
// have it as their local port.
func countHeld(sc *bufio.Scanner, port uint, clientPorts map[uint]bool) (int, error) {
	held := 0
	header := true
	for sc.Scan() {
		if header {
			header = false
			continue
		}

		// sl local_address rem_address st ...
		fields := strings.Fields(sc.Text())
		if len(fields) < 4 {
			return 0, fmt.Errorf("faulteip: unexpected /proc/net/tcp row %q", sc.Text())
		}
		local, err := portOf(fields[1])
		if err != nil {
			return 0, err
		}
		remote, err := portOf(fields[2])
		if err != nil {
			return 0, err
		}
		if remote == port && clientPorts[local] && heldStates[fields[3]] {
			held++
		}
	}

	return held, sc.Err()
}

// portOf reads the port of a /proc/net/tcp address such as 0100007F:C350.
func portOf(addr string) (uint, error) {
	_, hex, ok := strings.Cut(addr, ":")
	if !ok {
		return 0, fmt.Errorf("faulteip: unexpected /proc/net/tcp address %q", addr)
	}
	p, err := strconv.ParseUint(hex, 16, 16)
	if err != nil {
		return 0, fmt.Errorf("faulteip: unexpected /proc/net/tcp port %q: %w", hex, err)
	}

	return uint(p), nil
}
