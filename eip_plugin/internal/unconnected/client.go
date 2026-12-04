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

package unconnected

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/danomagnum/gologix"
)

// socketTimeoutDefault matches gologix's default, so a caller that sets no
// timeout waits the same on either transport.
const socketTimeoutDefault = 10 * time.Second

// Client reads CIP tags and attributes over Unconnected Send messages,
// without opening a CIP connection. Its methods are safe to call
// concurrently: each request/reply exchange holds the client to itself.
type Client struct {
	controller gologix.Controller
	timeout    time.Duration

	// mu guards everything below and is held for a whole request/reply
	// exchange, so two exchanges cannot interleave their frames on one
	// socket.
	mu      sync.Mutex
	conn    net.Conn
	handle  uint32
	route   []byte
	context uint64
}

// NewClient returns a client for the controller c. A socketTimeout of 0
// means 10 s. An empty c.Path sends the request to the controller itself;
// no default route is substituted.
func NewClient(c gologix.Controller, socketTimeout time.Duration) *Client {
	return &Client{controller: c, timeout: socketTimeout}
}

func (c *Client) socketTimeout() time.Duration {
	if c.timeout == 0 {
		return socketTimeoutDefault
	}

	return c.timeout
}

// endpoint is the controller's address as the client dials it.
func (c *Client) endpoint() string {
	port := c.controller.Port
	if port == 0 {
		port = 44818
	}

	return net.JoinHostPort(c.controller.IpAddress, strconv.Itoa(int(port)))
}

// Connect dials the controller and registers an encapsulation session. A
// failed attempt closes the socket it opened.
func (c *Client) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		return fmt.Errorf("already connected to the controller at %s", c.endpoint())
	}

	var route []byte
	if c.controller.Path != nil {
		var err error
		route, err = paddedRoute(c.controller.Path.Bytes())
		if err != nil {
			return fmt.Errorf("cannot route to the controller at %s; check the path setting: %w", c.endpoint(), err)
		}
	}

	timeout := c.socketTimeout()
	conn, err := net.DialTimeout("tcp", c.endpoint(), timeout)
	if err != nil {
		return fmt.Errorf("cannot connect to the controller at %s; check that it is powered on and reachable: %w", c.endpoint(), err)
	}

	handle, err := c.registerSession(conn, timeout)
	if err != nil {
		_ = conn.Close()

		return err
	}

	c.conn = conn
	c.handle = handle
	c.route = route

	return nil
}

// Connected reports whether the session is up. A lost socket, a reply frame
// the client cannot trust or an invalid session handle drops it; a refused
// request or a reply that does not fit the configured type does not.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.conn != nil
}

// Disconnect closes the TCP connection, which ends the session (Volume 2
// §2-5.3). No Forward Close is sent: there is no CIP connection to close.
func (c *Client) Disconnect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		return errors.New("client is already disconnected")
	}

	err := c.conn.Close()
	c.conn = nil
	c.handle = 0

	return err
}

// registerSession sends a RegisterSession on conn and returns the handle
// the target assigned. The caller holds mu.
func (c *Client) registerSession(conn net.Conn, timeout time.Duration) (uint32, error) {
	// Table 2-4.7: session handle 0, protocol version 1, session options 0
	body := make([]byte, 4)
	binary.LittleEndian.PutUint16(body, 1)

	c.context++
	context := c.context
	hdr := header{Command: cmdRegisterSession, Length: uint16(len(body)), Context: context}

	if err := writeFrame(conn, timeout, hdr, body); err != nil {
		return 0, fmt.Errorf("cannot register a session with the controller at %s: %w", c.endpoint(), err)
	}

	replyHdr, replyBody, err := readFrame(conn, timeout)
	if err != nil {
		return 0, fmt.Errorf("the controller at %s did not answer the session registration: %w", c.endpoint(), err)
	}
	if replyHdr.Command != cmdRegisterSession {
		return 0, fmt.Errorf("the controller at %s answered the session registration with another command; check that it is an EtherNet/IP device (command 0x%04X, want 0x%04X)",
			c.endpoint(), replyHdr.Command, cmdRegisterSession)
	}
	// §2-3.6 and Table 2-4.8: the reply carries the request's sender
	// context, so a reply that does not is not this request's answer
	if replyHdr.Context != context {
		return 0, fmt.Errorf("the controller at %s answered a different session registration; check that it is an EtherNet/IP device (sender context 0x%016X, want 0x%016X)",
			c.endpoint(), replyHdr.Context, context)
	}
	// §2-4.4.3: the Session Handle "shall be valid only if the Status
	// field is zero (0)"
	if replyHdr.Status != 0 {
		return 0, fmt.Errorf("the controller at %s refused the session registration; check that it is an EtherNet/IP device (encapsulation status 0x%04X)", c.endpoint(), replyHdr.Status)
	}
	// a policy of this client, not a rule of the spec: every later request
	// would carry handle 0, which reads as no session at all
	if replyHdr.SessionHandle == 0 {
		return 0, fmt.Errorf("the controller at %s registered the session with handle 0, which this client does not use; check that it is an EtherNet/IP device", c.endpoint())
	}
	// §2-3.7: the receiver "shall discard encapsulated packets with a
	// non-zero option field"
	if replyHdr.Options != 0 {
		return 0, fmt.Errorf("the controller at %s answered the session registration with encapsulation options 0x%08X, which must be 0; check that it is an EtherNet/IP device", c.endpoint(), replyHdr.Options)
	}
	// Table 2-4.8: the body is the protocol version and the session
	// options, two bytes each
	if len(replyBody) != 4 {
		return 0, fmt.Errorf("the controller at %s answered the session registration with %d bytes, not the 4 bytes of protocol version and session options; check that it is an EtherNet/IP device", c.endpoint(), len(replyBody))
	}
	// §2-4.4.3: "The Protocol Version field shall equal the requested
	// version if the originator was successfully registered."
	if version := binary.LittleEndian.Uint16(replyBody); version != 1 {
		return 0, fmt.Errorf("the controller at %s did not confirm encapsulation protocol version 1; check that it is an EtherNet/IP device (protocol version %d)", c.endpoint(), version)
	}
	// §2-4.4.3: the Options field returns the originator's value, which
	// "shall be zero"
	if options := binary.LittleEndian.Uint16(replyBody[2:]); options != 0 {
		return 0, fmt.Errorf("the controller at %s registered the session with session options 0x%04X, not the 0 this client asked for; check that it is an EtherNet/IP device", c.endpoint(), options)
	}

	return replyHdr.SessionHandle, nil
}

// roundTrip sends embedded, an embedded request, as an Unconnected Send and
// decodes the CIP reply with decode. A reply whose items or CIP reply header
// cannot be parsed drops the session, because the stream can no longer be
// trusted. An error from decode, about a reply's body, keeps the session:
// one misconfigured tag does not cost the other tags their reads.
func roundTrip[T any](c *Client, embedded []byte, decode func(cipReply) (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var zero T

	body, err := c.exchangeLocked(embedded)
	if err != nil {
		return zero, err
	}

	cip, err := unconnectedReplyItem(body)
	if err != nil {
		return zero, c.dropLocked(fmt.Errorf("the controller at %s sent a reply this client cannot read; reconnecting: %w", c.endpoint(), err))
	}
	reply, err := parseCIPReply(cip, embedded[0])
	if err != nil {
		return zero, c.dropLocked(fmt.Errorf("the controller at %s sent a reply this client cannot read; reconnecting: %w", c.endpoint(), err))
	}

	return decode(reply)
}

// exchangeLocked sends embedded as the embedded request of an Unconnected
// Send and returns the body of the matching SendRRData reply. The caller
// holds mu.
func (c *Client) exchangeLocked(embedded []byte) ([]byte, error) {
	if c.conn == nil {
		return nil, fmt.Errorf("not connected to the controller at %s", c.endpoint())
	}

	cip := buildUnconnectedSend(embedded, c.route)
	// Volume 2 §2-3.1: "a CIP UCMM message is still limited to 504 bytes
	// even when encapsulated"
	if len(cip) > ucmmMaxSize {
		return nil, fmt.Errorf("the request is %d bytes, and an unconnected message carries at most %d; shorten the tag name or the path setting", len(cip), ucmmMaxSize)
	}
	body := buildSendRRData(cip)

	c.context++
	context := c.context
	hdr := header{
		Command:       cmdSendRRData,
		Length:        uint16(len(body)),
		SessionHandle: c.handle,
		Context:       context,
	}

	if err := writeFrame(c.conn, c.socketTimeout(), hdr, body); err != nil {
		return nil, c.dropLocked(fmt.Errorf("lost the connection to the controller at %s while sending a request; reconnecting: %w", c.endpoint(), err))
	}

	replyHdr, replyBody, err := readFrame(c.conn, c.socketTimeout())
	if err != nil {
		return nil, c.dropLocked(fmt.Errorf("got no reply from the controller at %s; reconnecting: %w", c.endpoint(), err))
	}
	if replyHdr.Command != cmdSendRRData {
		return nil, c.dropLocked(fmt.Errorf("the controller at %s answered with another command; reconnecting (command 0x%04X, want 0x%04X)",
			c.endpoint(), replyHdr.Command, cmdSendRRData))
	}
	// Volume 2 §2-3.7: the receiver "shall discard encapsulated packets
	// with a non-zero option field", so such a reply is no answer, and the one
	// this request waits for may still be behind it
	if replyHdr.Options != 0 {
		return nil, c.dropLocked(fmt.Errorf("the controller at %s sent a reply with encapsulation options 0x%08X, which must be 0; reconnecting", c.endpoint(), replyHdr.Options))
	}
	// Volume 2 §2-6.3.1: the sender context matches an unconnected reply to
	// its request. A reply with another context is not this request's
	// answer, and the next exchange would take it for its own.
	if replyHdr.Context != context {
		return nil, c.dropLocked(fmt.Errorf("the controller at %s answered a different request; reconnecting (sender context 0x%016X, want 0x%016X)",
			c.endpoint(), replyHdr.Context, context))
	}
	if replyHdr.Status == encapStatusInvalidSession {
		return nil, c.dropLocked(fmt.Errorf("the controller at %s no longer knows this session; reconnecting (encapsulation status 0x0064, invalid session handle)", c.endpoint()))
	}
	if replyHdr.Status != 0 {
		return nil, fmt.Errorf("the controller at %s refused the request; check that it is an EtherNet/IP device that accepts unconnected messages (encapsulation status 0x%04X)", c.endpoint(), replyHdr.Status)
	}

	return replyBody, nil
}

// dropLocked closes the socket and forgets the session, and returns err.
// The caller holds mu.
func (c *Client) dropLocked(err error) error {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
	c.handle = 0

	return err
}

// writeFrame writes hdr and body to conn under a write deadline.
func writeFrame(conn net.Conn, timeout time.Duration, hdr header, body []byte) error {
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return fmt.Errorf("problem setting write deadline: %w", err)
	}

	buf := bytes.NewBuffer(make([]byte, 0, 24+len(body)))
	if err := binary.Write(buf, binary.LittleEndian, hdr); err != nil {
		return fmt.Errorf("problem writing header to buffer: %w", err)
	}
	buf.Write(body)

	if _, err := conn.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("problem writing to socket: %w", err)
	}

	return nil
}

// readFrame reads one encapsulation reply under a read deadline: the
// 24-byte header, then the body its Length announces.
func readFrame(conn net.Conn, timeout time.Duration) (header, []byte, error) {
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return header{}, nil, fmt.Errorf("problem setting read deadline: %w", err)
	}

	var hdr header
	if err := binary.Read(conn, binary.LittleEndian, &hdr); err != nil {
		return header{}, nil, fmt.Errorf("problem reading header from socket: %w", err)
	}

	body := make([]byte, hdr.Length)
	if len(body) > 0 {
		if _, err := io.ReadFull(conn, body); err != nil {
			return hdr, nil, fmt.Errorf("problem reading socket payload: %w", err)
		}
	}

	return hdr, body, nil
}
