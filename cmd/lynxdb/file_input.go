package main

import (
	"bufio"
	"io"
)

// fileScanner returns an empty token for a skipped line so a bulk action
// cannot take the next action as its document.
type fileScanner struct {
	*bufio.Scanner
	skipped bool
}

func scanFile(r io.Reader, path string) *fileScanner {
	if path == "" {
		path = "stdin"
	}
	s := &fileScanner{Scanner: bufio.NewScanner(r)}
	// Allow a full line followed by CRLF. Once the buffer fills, drain
	// through LF without retaining any more of the line.
	s.Buffer(make([]byte, 64<<10), maxIngestLine+2)
	line := 1
	draining := false
	s.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		n, token, err := bufio.ScanLines(data, atEOF)
		if token == nil && !atEOF && len(data) < maxIngestLine+2 && !draining {
			return 0, nil, nil
		}
		if token == nil && !atEOF {
			draining = true
			return len(data), nil, nil
		}
		s.skipped = draining || len(token) > maxIngestLine
		if s.skipped {
			printWarning("%s: line %d exceeds 1 MiB, skipped", path, line)
			draining = false
			token = []byte{}
		}
		line++
		return n, token, err
	})
	return s
}
