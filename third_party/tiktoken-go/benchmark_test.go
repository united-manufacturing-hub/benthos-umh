package tiktoken

import (
	"fmt"
	"strings"
	"testing"
)

// benchmarkCorpus replaces upstream's test/test.txt, which the Go module zip
// does not ship. It mixes ASCII, CJK, punctuation, digits and whitespace so the
// split regex exercises every alternative.
const benchmarkCorpus = "The quick brown fox jumps over the lazy dog. It's 2026, isn't it?\n" +
	"你好，世界！Grüße aus Köln — 12345 apples cost $6.78.\n" +
	"\tfunc main() { fmt.Println(\"hello world!\") }   \n\n"

func BenchmarkEncoding(b *testing.B) {
	tkm, err := EncodingForModel("gpt-4o")
	if err != nil {
		b.Fatal(err)
	}

	for _, repeat := range []int{1, 10, 100, 1000} {
		text := strings.Repeat(benchmarkCorpus, repeat)
		b.Run(fmt.Sprintf("%dB", len(text)), func(b *testing.B) {
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				tkm.Encode(text, nil, nil)
			}
		})
	}
}
