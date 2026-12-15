package tiktoken

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingTransport fails every request and counts it, so a test can show the
// loader made none.
type countingTransport struct{ requests atomic.Int32 }

func (c *countingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return nil, errors.New("network access is not allowed in this test")
}

// noNetwork routes the default HTTP client through a transport that fails, so
// a test using it fails loudly if the loader ever makes a request again. The
// loader reads no cache directory, so none is set.
func noNetwork(t *testing.T) *countingTransport {
	t.Helper()
	transport := &countingTransport{}
	previous := http.DefaultTransport
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = previous })
	return transport
}

func TestBuiltinEncodingsLoadWithoutNetwork(t *testing.T) {
	transport := noNetwork(t)

	// getEncoding caches encodings for the life of the process. Clear the
	// cache so this test reaches the loader whatever ran before it.
	l.Lock()
	encodingMap = make(map[string]*Encoding)
	l.Unlock()

	for _, name := range []string{MODEL_O200K_BASE, MODEL_CL100K_BASE, MODEL_P50K_BASE, MODEL_P50K_EDIT, MODEL_R50K_BASE} {
		t.Run(name, func(t *testing.T) {
			enc, err := getEncoding(name)
			require.NoError(t, err)
			assert.NotEmpty(t, enc.MergeableRanks)
		})
	}
	assert.Zero(t, transport.requests.Load(), "the loader made a network request")
}

func TestOtherVocabularyURLsAreRefusedWithoutARequest(t *testing.T) {
	transport := noNetwork(t)

	for _, url := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"https://example.com/encodings/cl100k_base.tiktoken",
		"http://openaipublic.blob.core.windows.net/encodings/cl100k_base.tiktoken",
	} {
		_, err := NewDefaultBpeLoader().LoadTiktokenBpe(url)
		require.ErrorContains(t, err, "does not download vocabularies", url)
	}
	assert.Zero(t, transport.requests.Load(), "the loader made a network request")
}

// The file exists, so the error proves the loader refused to read it.
func TestLocalVocabularyFileIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tiny.tiktoken")
	require.NoError(t, os.WriteFile(path, []byte("YQ== 0\nYg== 1\n"), 0o600))

	_, err := NewDefaultBpeLoader().LoadTiktokenBpe(path)
	require.ErrorContains(t, err, "is not a built-in vocabulary")
}

func TestEmbeddedVocabulariesMatchOpenAIHashes(t *testing.T) {
	for url := range builtinVocabularies {
		_, ok, err := embeddedVocabulary(url)
		assert.True(t, ok, url)
		assert.NoError(t, err, url)
	}
}
