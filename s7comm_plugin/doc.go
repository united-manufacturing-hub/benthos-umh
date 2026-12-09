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
// and registers the s7comm input. The input reads through the plcClient
// interface, so the S7 library is imported in one file only. Each file names
// its role in a comment at its top.
package s7comm_plugin
