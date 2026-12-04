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

// Package s7comm_plugin reads from Siemens S7 PLCs over the S7comm protocol
// and registers the s7comm input.
//
// The input reads through the Client interface, so the S7 library is imported
// in one file only. The files by role:
//
//   - input.go: the Benthos input, its config spec and the read loop.
//   - client.go: Client, Item and clientFactory, the boundary to the library.
//   - client_gos7.go: the adapter for the gos7 library, the only file that imports it.
//   - connection.go: the connection settings.
//   - address.go: the address grammar, from the string a user types to an Item.
//   - constants.go: the tokens of an address and the codes of the protocol.
//   - codec.go: decodes the bytes of a read into a value.
//   - batch.go: splits items into requests that fit the protocol limits.
//
// A token is a part of an address as the user types it, such as DB or DW. A
// code is the number the protocol uses for it in a request.
package s7comm_plugin
