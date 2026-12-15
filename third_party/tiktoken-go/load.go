package tiktoken

import (
	"encoding/base64"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type BpeLoader interface {
	LoadTiktokenBpe(tiktokenBpeFile string) (map[string]int, error)
}

// readFile returns a vocabulary from the copy embedded in the binary when
// blobpath is one of the built-in vocabulary URLs, and reads blobpath from the
// local file system otherwise. It never makes a network request: upstream
// downloaded any http:// or https:// blobpath with http.Get, which Aikido
// flagged as CWE-918 (ENG-9009) and which kept text_chunker from starting
// without internet access (ENG-8738). Any other URL is refused.
func readFile(blobpath string) ([]byte, error) {
	if blobpath == "" {
		return nil, fmt.Errorf("blobpath cannot be empty")
	}
	if contents, ok, err := embeddedVocabulary(blobpath); ok {
		return contents, err
	}
	if strings.HasPrefix(blobpath, "http://") || strings.HasPrefix(blobpath, "https://") {
		return nil, fmt.Errorf("tiktoken: %s is not a built-in vocabulary, and this build does not download vocabularies", blobpath)
	}
	return os.ReadFile(blobpath)
}

func loadTiktokenBpe(tiktokenBpeFile string) (map[string]int, error) {
	contents, err := readFile(tiktokenBpeFile)
	if err != nil {
		return nil, err
	}

	bpeRanks := make(map[string]int)
	for _, line := range strings.Split(string(contents), "\n") {
		if line == "" {
			continue
		}
		parts := strings.Split(line, " ")
		token, err := base64.StdEncoding.DecodeString(parts[0])
		if err != nil {
			return nil, err
		}
		rank, err := strconv.Atoi(parts[1])
		if err != nil {
			return nil, err
		}
		bpeRanks[string(token)] = rank
	}
	return bpeRanks, nil
}

type defaultBpeLoader struct{}

func (l *defaultBpeLoader) LoadTiktokenBpe(tiktokenBpeFile string) (map[string]int, error) {
	return loadTiktokenBpe(tiktokenBpeFile)
}

func NewDefaultBpeLoader() BpeLoader {
	return &defaultBpeLoader{}
}
