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
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/danomagnum/gologix"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// tagPathBytes is the requested path of a tag name: one ANSI symbolic
// segment, 0x91, the length, the bytes and the pad of an odd one.
func tagPathBytes(name string) []byte {
	p := []byte{0x91, byte(len(name))}
	p = append(p, name...)
	if len(p)%2 == 1 {
		p = append(p, 0)
	}

	return p
}

// attrPathBytes is the requested path of a Get Attribute Single: class,
// instance, attribute, each in its 8-bit logical segment.
func attrPathBytes(cls byte, inst byte, attr byte) []byte {
	return []byte{0x20, cls, 0x24, inst, 0x30, attr}
}

// putDint puts a tag in the target's table whose reply announces a DINT.
func putDint(srv *faulteip.Server, name string, value int32) *faulteip.Tag {
	return srv.PutTag(tagPathBytes(name), 0xC4, binary.LittleEndian.AppendUint32(nil, uint32(value)))
}

// connectedClient puts a tag in the target's table and returns a client
// connected to it.
func connectedClient(t *testing.T, srv *faulteip.Server) *Client {
	t.Helper()

	client := newTestClient(srv)
	if err := client.Connect(); err != nil {
		t.Fatalf("could not set the test up: Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })

	return client
}

// TestReadTagDint pins the whole read against faulteip's reply bytes: a
// DINT 12345 reads back as one unconnected Read Tag, answered
// CC 00 00 00 C4 00 39 30 00 00.
func TestReadTagDint(t *testing.T) {
	srv := faulteip.New(t)
	putDint(srv, "dint", 12345)
	client := connectedClient(t, srv)

	var v int32
	if err := client.Read("dint", &v); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if v != 12345 {
		t.Errorf("Read got %d, want 12345", v)
	}

	c := onlyConn(t, srv)
	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
	if c.LargeForwardOpens()+c.ForwardOpens() != 0 {
		t.Error("the read opened a CIP connection, which this transport never does")
	}
	if !c.Open() {
		t.Fatal("the read closed the session")
	}
}

// TestReadTagTypes pins the scalar types the input reads, each against the
// type the target's table announces.
func TestReadTagTypes(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPathBytes("real"), 0xCA, binary.LittleEndian.AppendUint32(nil, math.Float32bits(12345)))
	srv.PutTag(tagPathBytes("bool"), 0xC1, []byte{0x01})
	srv.PutTag(tagPathBytes("str"), 0x0FA0,
		slices.Concat(make([]byte, 2), binary.LittleEndian.AppendUint32(nil, 5), []byte("Hello")))
	client := connectedClient(t, srv)

	var f float32
	if err := client.Read("real", &f); err != nil {
		t.Fatalf("Read real: %v", err)
	}
	if f != 12345 {
		t.Errorf("Read real got %v, want 12345", f)
	}

	var b bool
	if err := client.Read("bool", &b); err != nil {
		t.Fatalf("Read bool: %v", err)
	}
	if !b {
		t.Error("Read bool got false, want true")
	}

	var s string
	if err := client.Read("str", &s); err != nil {
		t.Fatalf("Read string: %v", err)
	}
	if s != "Hello" {
		t.Errorf("Read string got %q, want %q", s, "Hello")
	}
}

// TestReadBitOfADint pins the bit access: a tag name like "dint.5" sends
// only the tag's segment — CIP carries no bit on the wire — and the bit is
// taken from the value the reply carries, so the target's table needs one
// entry for the tag, not for the bit.
func TestReadBitOfADint(t *testing.T) {
	srv := faulteip.New(t)
	putDint(srv, "dint", 1<<5)
	client := connectedClient(t, srv)

	var bit bool
	if err := client.Read("dint.5", &bit); err != nil {
		t.Fatalf("Read dint.5: %v", err)
	}
	if !bit {
		t.Error("Read dint.5 got false, want the bit 5 of 32")
	}

	bit = true
	if err := client.Read("dint.0", &bit); err != nil {
		t.Fatalf("Read dint.0: %v", err)
	}
	if bit {
		t.Error("Read dint.0 got true, want bit 0 of 32")
	}
}

// TestReadAnArray pins an array read: one unconnected Read Tag for all
// elements, answered with the type word and every element's bytes.
func TestReadAnArray(t *testing.T) {
	srv := faulteip.New(t)
	value := slices.Concat(
		binary.LittleEndian.AppendUint32(nil, 10),
		binary.LittleEndian.AppendUint32(nil, 20),
		binary.LittleEndian.AppendUint32(nil, 30),
	)
	srv.PutTag(tagPathBytes("arr"), 0xC4, value)
	client := connectedClient(t, srv)

	arr := make([]int32, 3)
	if err := client.Read("arr", arr); err != nil {
		t.Fatalf("Read arr: %v", err)
	}
	if arr[0] != 10 || arr[1] != 20 || arr[2] != 30 {
		t.Errorf("Read arr got %v, want [10 20 30]", arr)
	}
	if c := onlyConn(t, srv); c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1: one read carries the whole array", c.UnconnectedReads())
	}
}

// TestReadABoolArray pins the packed BOOL array: CIP carries 32 bits to a
// word, so the request reads one UDINT word per 32 elements, as gologix's
// connected read does, and a length that is not a multiple of 32 is
// refused before anything is sent.
func TestReadABoolArray(t *testing.T) {
	srv := faulteip.New(t)
	words := slices.Concat(
		binary.LittleEndian.AppendUint32(nil, 1),
		binary.LittleEndian.AppendUint32(nil, 1<<31),
	)
	srv.PutTag(tagPathBytes("boolarr"), 0xC8, words)
	client := connectedClient(t, srv)

	arr := make([]bool, 64)
	if err := client.Read("boolarr", arr); err != nil {
		t.Fatalf("Read boolarr: %v", err)
	}
	if !arr[0] || arr[1] {
		t.Errorf("Read boolarr got word 0 as %v…, want only bit 0", arr[:2])
	}
	if arr[32] || !arr[63] {
		t.Errorf("Read boolarr got word 1 wrong, want only bit 31 of the word")
	}

	odd := make([]bool, 3)
	if err := client.Read("boolarr", odd); err == nil {
		t.Error("a []bool of 3 elements was accepted, want the multiple-of-32 error")
	}
	if c := onlyConn(t, srv); c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1: the refused length sent nothing", c.UnconnectedReads())
	}
}

// TestReadAStringArray pins the string array shape the parser copies from
// gologix's Read_single: each element pads to the fixed 82 bytes the
// structure gives every element of an array, whatever its own length says.
func TestReadAStringArray(t *testing.T) {
	srv := faulteip.New(t)
	element := func(s string) []byte {
		padded := make([]byte, 82)
		copy(padded, s)

		return slices.Concat(make([]byte, 2), binary.LittleEndian.AppendUint32(nil, uint32(len(s))), padded)
	}
	srv.PutTag(tagPathBytes("strs"), 0x0FA0, slices.Concat(element("one"), element("two")))
	client := connectedClient(t, srv)

	arr := make([]string, 2)
	if err := client.Read("strs", arr); err != nil {
		t.Fatalf("Read strs: %v", err)
	}
	if arr[0] != "one" || arr[1] != "two" {
		t.Errorf("Read strs got %q and %q, want %q and %q", arr[0], arr[1], "one", "two")
	}
}

// TestReadAStruct pins the struct read a *any receives: the reply's
// structure header consumed, the structure's bytes handed over, the way
// gologix's Read fills a *any with the bytes.
func TestReadAStruct(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPathBytes("udt"), 0x0FA0,
		slices.Concat([]byte{0xCE, 0x0F}, binary.LittleEndian.AppendUint32(nil, 42)))
	client := connectedClient(t, srv)

	var value any
	if err := client.Read("udt", &value); err != nil {
		t.Fatalf("Read udt: %v", err)
	}
	bytes, ok := value.([]byte)
	if !ok {
		t.Fatalf("Read udt filled a %T, want the structure's bytes", value)
	}
	if !slices.Equal(bytes, binary.LittleEndian.AppendUint32(nil, 42)) {
		t.Errorf("Read udt got % X, want the structure's bytes 39 30 00 00", bytes)
	}
}

// TestReadAProgramScopedTagWithAnArrayIndex pins the tag-name grammar this
// package copies from gologix's ioi.go: the program prefix and the tag
// each ride as their own symbolic segment, the index as an element
// segment, and the name is lowercased. The requested path the target
// answers is built here by hand, so the grammar cannot be verified
// against itself.
func TestReadAProgramScopedTagWithAnArrayIndex(t *testing.T) {
	srv := faulteip.New(t)
	// "program:prog" and "mytag[3]": 0x91 0C "program:prog", 0x91 05
	// "mytag" 00, 0x28 03
	path := slices.Concat(tagPathBytes("program:prog"), tagPathBytes("mytag"), []byte{0x28, 0x03})
	putDint(srv, "unused", 0)
	srv.PutTag(path, 0xC4, binary.LittleEndian.AppendUint32(nil, 77))
	client := connectedClient(t, srv)

	var v int32
	if err := client.Read("Program:Prog.MyTag[3]", &v); err != nil {
		t.Fatalf("Read Program:Prog.MyTag[3]: %v", err)
	}
	if v != 77 {
		t.Errorf("Read got %d, want 77", v)
	}
}

// TestReadWithAnEmptyRoutePath pins the no-default-route contract: a
// controller configured with no path is asked with a zero-length route
// path, and never routed through a backplane guess. The target serves
// whatever route arrives.
func TestReadWithAnEmptyRoutePath(t *testing.T) {
	srv := faulteip.New(t)
	putDint(srv, "dint", 7)
	client := newTestClientPath(srv, "")
	if err := client.Connect(); err != nil {
		t.Fatalf("could not set the test up: Connect with an empty route: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })

	var v int32
	if err := client.Read("dint", &v); err != nil {
		t.Fatalf("Read with an empty route: %v", err)
	}
	if v != 7 {
		t.Errorf("Read got %d, want 7", v)
	}
}

// TestGetAttrSingle pins the attribute read: no type word in the reply,
// the attribute's bytes in the item, readable with the CIPItem's own
// methods.
func TestGetAttrSingle(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(attrPathBytes(1, 1, 6), 0xC4, binary.LittleEndian.AppendUint32(nil, 0xDEADBEEF))
	client := connectedClient(t, srv)

	item, err := client.GetAttrSingle(gologix.CIPClass(1), gologix.CIPInstance(1), gologix.CIPAttribute(6))
	if err != nil {
		t.Fatalf("GetAttrSingle: %v", err)
	}
	serial, err := item.Uint32()
	if err != nil {
		t.Fatalf("reading the attribute out of the item: %v", err)
	}
	if serial != 0xDEADBEEF {
		t.Errorf("GetAttrSingle got 0x%08X, want 0xDEADBEEF", serial)
	}
	if c := onlyConn(t, srv); c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
}

// TestARefusedReadSurfacesItsStatusThroughTheHelper pins the status
// surfacing: a read the target refuses comes back as an error whose status
// is a statusError — the general status and every additional word
// in wire order — with the tag named, and the session survives the
// refusal, because the target answered.
func TestARefusedReadSurfacesItsStatusThroughTheHelper(t *testing.T) {
	srv := faulteip.New(t)
	dint := putDint(srv, "dint", 1)
	other := putDint(srv, "other", 2)
	refuse := srv.RefuseTagRead(dint, 0x04, 0x0311, 0x0312)
	client := connectedClient(t, srv)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("the refused read succeeded")
	}
	if refuse.Count() != 1 {
		t.Fatalf("the target never refused the read, so this test proved nothing")
	}
	if v != 0 {
		t.Errorf("the refused read wrote %d into the destination, want it untouched", v)
	}
	if !strings.Contains(err.Error(), "dint") {
		t.Errorf("the error %q does not name the tag", err)
	}

	status, ok := statusOf(err)
	if !ok {
		t.Fatalf("statusOf found no status in %q", err)
	}
	if status.general != 0x04 {
		t.Errorf("general status = 0x%02X, want 0x04", status.general)
	}
	if !slices.Equal(status.additional, []uint16{0x0311, 0x0312}) {
		t.Errorf("additional status = %04X, want 0311 0312 in wire order", status.additional)
	}
	if len(status.data) != 0 {
		t.Errorf("a refused read attached %d bytes of data, want none", len(status.data))
	}
	if !strings.Contains(err.Error(), "0x0311") || !strings.Contains(err.Error(), "0x0312") {
		t.Errorf("the error %q does not show the additional status words", err)
	}

	// the refusal is per-tag and per-request: the session is up, another
	// tag still reads, and the refused one is refused again
	if !client.Connected() {
		t.Fatal("a refused read dropped the session")
	}
	if err := client.Read("other", &v); err != nil {
		t.Fatalf("a read after a refusal: %v", err)
	}
	if v != 2 {
		t.Errorf("the other tag read %d, want 2", v)
	}
	_ = other // the handle proves the tag is in the table, nothing more
	if err := client.Read("dint", &v); err == nil {
		t.Error("the refused tag read on the second attempt")
	}
	if refuse.Count() != 2 {
		t.Errorf("Count = %d after two refused reads, want 2", refuse.Count())
	}
}

// TestAnUnknownTagSurfacesItsStatus pins the read of a tag the target does
// not have: answered with a CIP status, never by dropping the connection,
// so the status reaches the skip path instead of a transport error.
func TestAnUnknownTagSurfacesItsStatus(t *testing.T) {
	srv := faulteip.New(t)
	putDint(srv, "dint", 1)
	client := connectedClient(t, srv)

	var v int32
	err := client.Read("missing", &v)
	if err == nil {
		t.Fatal("the read of an unknown tag succeeded")
	}
	status, ok := statusOf(err)
	if !ok {
		t.Fatalf("statusOf found no status in %q", err)
	}
	if status.general != 0x05 {
		t.Errorf("general status = 0x%02X, want 0x05 (path destination unknown)", status.general)
	}
	if !client.Connected() {
		t.Error("an unknown tag dropped the session")
	}
}

// TestARefusedAttributeSurfacesItsStatus pins that the attribute read's
// refusals surface as the same statusError: the arm method refuses both
// read services of a tag.
func TestARefusedAttributeSurfacesItsStatus(t *testing.T) {
	srv := faulteip.New(t)
	attr := srv.PutTag(attrPathBytes(1, 1, 1), 0xC4, binary.LittleEndian.AppendUint32(nil, 1))
	refuse := srv.RefuseTagRead(attr, 0x08)
	client := connectedClient(t, srv)

	_, err := client.GetAttrSingle(gologix.CIPClass(1), gologix.CIPInstance(1), gologix.CIPAttribute(1))
	if err == nil {
		t.Fatal("the refused attribute read succeeded")
	}
	if refuse.Count() != 1 {
		t.Fatalf("the target never refused the read, so this test proved nothing")
	}
	status, ok := statusOf(err)
	if !ok {
		t.Fatalf("statusOf found no status in %q", err)
	}
	if status.general != 0x08 {
		t.Errorf("general status = 0x%02X, want 0x08", status.general)
	}
	if !client.Connected() {
		t.Error("a refused attribute read dropped the session")
	}
}

// TestConcurrentReadsEachGetTheirOwnReply pins that a Client is safe to
// call concurrently: each exchange holds the client, so every read gets
// its own tag's value and the session stays up.
func TestConcurrentReadsEachGetTheirOwnReply(t *testing.T) {
	srv := faulteip.New(t)
	putDint(srv, "a", 1)
	putDint(srv, "b", 2)
	client := connectedClient(t, srv)

	var wg sync.WaitGroup
	errs := make(chan error, 8*20)
	for g := range 8 {
		tag, want := "a", int32(1)
		if g%2 == 1 {
			tag, want = "b", 2
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				var v int32
				if err := client.Read(tag, &v); err != nil {
					errs <- err
					return
				}
				if v != want {
					errs <- fmt.Errorf("tag %s read %d, want %d", tag, v, want)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}
	if !client.Connected() {
		t.Error("concurrent reads dropped the session")
	}
}
