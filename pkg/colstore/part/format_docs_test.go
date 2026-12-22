package part

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A reader refuses parts of any version other than LXPT v1, so the storage
// documentation must name version 1, the 64-byte trailer, and the TLV footer.
func TestStoragePageNamesTheFormatVersions(t *testing.T) {
	t.Parallel()
	const page = "docs/site/docs/architecture/storage.md"
	text, err := os.ReadFile(filepath.Join("..", "..", "..", page))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(text)
	for _, want := range []string{
		fmt.Sprintf("`LXPT` magic and version %d", formatVersion),
		fmt.Sprintf("%d-byte trailer", trailerSize),
		"TLV footer",
	} {
		if !strings.Contains(doc, want) {
			t.Fatalf("%s does not say %q", page, want)
		}
	}
}
