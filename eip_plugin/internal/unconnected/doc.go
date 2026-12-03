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

// Package unconnected reads CIP tags over Unconnected Send messages (UCMM)
// without the CIP connection a Forward Open would open, on gologix's
// exported API only: gologix's own envelope for this — eipHeader,
// send_recv_data, newItem and the cipItem_* constants — is unexported, and
// there is no vendored copy to patch, so this package builds its own frames
// (ENG-8529).
//
// A Client is a drop-in [github.com/united-manufacturing-hub/benthos-umh/eip_plugin.CIPReader]:
// Connect is a TCP connection and a RegisterSession, every read travels as
// the embedded request of an Unconnected Send, and Disconnect is a plain
// socket close — never a Forward Close, because this transport never opened
// a CIP connection to close. A controller that answers UCMM but implements
// no Forward Open at all — Volume 1 Table 3-5.7 makes Forward_Open
// Conditional and Large_Forward_Open Optional — is this transport's reason
// to exist.
//
// # Status
//
// A reply that carries a CIP status comes back as a [*StatusError], whose
// status a caller reads through [StatusOf], the one helper for it, and
// whose text names the same status, the additional words included, for a
// log line; nothing outside this package reads a status yet. A reply with
// general status 0x06 is a partial transfer: an over-budget Read Tag whose
// partial data is attached to the error for diagnosis, never a value
// handed to the pipeline and never an error whose payload is discarded.
// Rockwell, 1756-PM020I-EN-P
// p. 18: "Any data that fits into the reply packet is returned, even if it
// does not all fit. If all the data does not fit into the packet, the
// error 0x06 is returned along with the data."
//
// # Reply matching
//
// Every request carries a sender context the target echoes, and a reply
// that does not carry the context of the request that is waiting for it is
// not that request's answer (Volume 2 §2-6.3.1). A mismatched reply drops
// the session instead of being consumed, which is the defect ENG-8438
// describes — values published under the wrong tag after a stale reply —
// closed for this path. A RegisterSession reply that mismatches fails the
// connect and closes the socket the attempt opened, so the handle such a
// reply carries is never used.
//
// # Reference implementations, not citations
//
// The tag-name grammar of parseTagPath and the string shapes the Read
// paths parse are copied from gologix's ioi.go and read.go: every client
// that reads a Logix controller sends the same bytes, but the Rockwell
// publication stating the forms was not located while this package was
// written, so gologix is the reference implementation here, not a
// citation. No byte string in this package has been seen on a real wire.
//
// # What it is not
//
// It reads tags and attributes; it does not write, does not batch Multiple
// Service Packets, and does not send Read Tag Fragmented — an over-budget
// read fails per tag with its partial data attached instead. The client
// never substitutes a default route path: a controller with no Path
// configured is asked with a zero-length route, not routed through a
// backplane guess.
package unconnected
