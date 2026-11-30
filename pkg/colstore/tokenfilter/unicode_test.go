package tokenfilter

import (
	"testing"
	"unicode"
)

// tokenUnicode is the Unicode version of the toolchain that mise pins,
// whose letters, digits and lowercase forms make the tokens of a part.
const tokenUnicode = "15.0.0"

// Tokens are runes that unicode takes for letters and digits, lowercased as
// it lowercases them. The filters of a part hold tokens of that rule and its
// indexes hold words of it, so the rule is part of the part format, and a Go
// release of another Unicode version changes it.
func TestTokensFollowThePinnedUnicodeVersion(t *testing.T) {
	if unicode.Version != tokenUnicode {
		t.Fatalf("Go has Unicode %s and the part format's tokens follow %s: the token rule is part of the part format, so a new Unicode version needs a part format version, or a decision that it needs none, before tokenUnicode moves",
			unicode.Version, tokenUnicode)
	}
}
