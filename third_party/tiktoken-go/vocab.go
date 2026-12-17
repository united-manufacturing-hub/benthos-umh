package tiktoken

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io"
)

// The vocabulary files OpenAI publishes for the built-in encodings, gzipped.
// Each must match the SHA-256 that OpenAI's tiktoken pins for it as
// expected_hash in tiktoken_ext/openai_public.py; see README.md for how to
// refresh them.
//
//go:embed vocab/*.tiktoken.gz
var vocabularyFS embed.FS

type vocabulary struct {
	file   string
	sha256 string
}

// builtinVocabularies maps the URLs in encoding.go to their embedded copy.
var builtinVocabularies = map[string]vocabulary{
	"https://openaipublic.blob.core.windows.net/encodings/o200k_base.tiktoken": {
		file:   "vocab/o200k_base.tiktoken.gz",
		sha256: "446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d",
	},
	"https://openaipublic.blob.core.windows.net/encodings/cl100k_base.tiktoken": {
		file:   "vocab/cl100k_base.tiktoken.gz",
		sha256: "223921b76ee99bde995b7ff738513eef100fb51d18c93597a113bcffe865b2a7",
	},
	"https://openaipublic.blob.core.windows.net/encodings/p50k_base.tiktoken": {
		file:   "vocab/p50k_base.tiktoken.gz",
		sha256: "94b5ca7dff4d00767bc256fdd1b27e5b17361d7b8a5f968547f9f23eb70d2069",
	},
	"https://openaipublic.blob.core.windows.net/encodings/r50k_base.tiktoken": {
		file:   "vocab/r50k_base.tiktoken.gz",
		sha256: "306cd27f03c1a714eca7108e03d66b7dc042abe8c258b44c199a7ed9838dd930",
	},
}

// embeddedVocabulary returns the embedded vocabulary for blobpath and whether
// blobpath is a built-in vocabulary URL. The error is non-nil only when
// blobpath is built-in and its embedded copy cannot be served.
func embeddedVocabulary(blobpath string) ([]byte, bool, error) {
	v, ok := builtinVocabularies[blobpath]
	if !ok {
		return nil, false, nil
	}
	compressed, err := vocabularyFS.ReadFile(v.file)
	if err != nil {
		return nil, true, fmt.Errorf("tiktoken: read embedded %s: %w", v.file, err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, true, fmt.Errorf("tiktoken: decompress embedded %s: %w", v.file, err)
	}
	defer zr.Close()
	contents, err := io.ReadAll(zr)
	if err != nil {
		return nil, true, fmt.Errorf("tiktoken: decompress embedded %s: %w", v.file, err)
	}
	sum := sha256.Sum256(contents)
	if got := hex.EncodeToString(sum[:]); got != v.sha256 {
		return nil, true, fmt.Errorf("tiktoken: embedded %s has SHA-256 %s, want %s", v.file, got, v.sha256)
	}
	return contents, true, nil
}
