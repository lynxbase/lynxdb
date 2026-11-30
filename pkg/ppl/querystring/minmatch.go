package querystring

import (
	"fmt"
	"strconv"
	"strings"
)

// MinimumShouldMatch returns how many of optional clauses a value of
// OpenSearch's minimum_should_match asks for: a count (2), a count to leave
// out (-1), a share (75%), a share to leave out (-25%), or conditions such
// as "3<90%" and "2<-25% 9<-3", of which the last one whose number the
// clauses exceed decides, and all of them are required up to the first. The
// result is from 0 to optional.
func MinimumShouldMatch(spec string, optional int) (int, error) {
	bad := fmt.Errorf("minimum_should_match must be a number of clauses such as 2 or -1, a share such as 75%% or -25%%, or conditions such as 3<90%%, not %q", spec)
	result := optional
	if strings.Contains(spec, "<") {
		spec = strings.Join(strings.Fields(strings.ReplaceAll(spec, "<", " < ")), " ")
		for _, part := range strings.Fields(strings.ReplaceAll(spec, " < ", "<")) {
			bound, rest, _ := strings.Cut(part, "<")
			upper, err := strconv.Atoi(bound)
			if err != nil || strings.Contains(rest, "<") {
				return 0, bad
			}
			if optional <= upper {
				break
			}
			if result, err = MinimumShouldMatch(rest, optional); err != nil {
				return 0, bad
			}
		}

		return result, nil
	}
	spec = strings.TrimSpace(spec)
	if share, ok := strings.CutSuffix(spec, "%"); ok {
		percent, err := strconv.Atoi(share)
		if err != nil {
			return 0, bad
		}
		// The rounding of 32-bit floats decides at exact shares, as it
		// does in OpenSearch.
		if part := float32(result*percent) * (float32(1) / 100); part < 0 {
			result += int(part)
		} else {
			result = int(part)
		}
	} else {
		n, err := strconv.Atoi(spec)
		if err != nil {
			return 0, bad
		}
		if n < 0 {
			n += result
		}
		result = n
	}

	return min(max(result, 0), optional), nil
}
