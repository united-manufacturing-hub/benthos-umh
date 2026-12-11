# tiktoken-go v0.1.8

This is a local patch of the Go proxy module `github.com/pkoukk/tiktoken-go@v0.1.8` (upstream commit `a739a6d7dbd16d4faf74be0fd9abc5ed3b872d93`, module sum `h1:85ENo+3FpWgAACBaEUVp+lctuTcYUO7BtmfhlN/QTRo=`). The root module retains the upstream module path so all callers use the same tokenizer. The upstream MIT license is preserved.

The patch changes the regex engine to `github.com/dlclark/regexp2/v2` and uses rune offsets when slicing text. Token ranks, vocabulary loading, and cache behavior are unchanged. The tests compare token sequences in order, and the benchmark uses an inline corpus because the module zip does not ship upstream's `test/test.txt`. Drop the replacement once the upstream tokenizer (or its upstream consumers) no longer imports the legacy engine.

`make test-tiktoken` runs this module's tests, which `make test` skips because this is a separate module. It also fails if `github.com/dlclark/regexp2` v1 is linked into `cmd/benthos` again.
