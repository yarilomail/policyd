// Package policy reads and writes the Postfix policy delegation protocol:
// a request is name=value lines ended by an empty line, the reply is one
// action=... line and an empty line.
package policy

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Request is the attributes of one request. A repeated name keeps its
// first value.
type Request map[string]string

// Limits bound one request.
type Limits struct {
	MaxBytes      int
	MaxAttributes int
}

// Errors of a request that is not valid. The caller logs a warning and closes
// the connection without a reply, as the protocol requires.
var (
	ErrTooLarge      = errors.New("policy: request larger than request_max_bytes")
	ErrTooManyAttrs  = errors.New("policy: request has more attributes than request_max_attributes")
	ErrMalformedLine = errors.New("policy: line without \"=\"")
	ErrTruncated     = errors.New("policy: connection closed inside a request")
)

// ReadRequest reads one request. io.EOF means the client closed the
// connection between requests.
func ReadRequest(r *bufio.Reader, lim Limits) (Request, error) {
	req := Request{}
	read := 0
	lines := 0
	for {
		line, err := readLine(r, lim.MaxBytes-read)
		read += len(line)
		if err != nil {
			if errors.Is(err, io.EOF) {
				if lines == 0 && line == "" {
					return nil, io.EOF
				}
				return nil, ErrTruncated
			}
			return nil, err
		}
		lines++
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line == "" {
			if len(req) == 0 {
				// An empty line alone is no request: wait for the next one.
				lines = 0
				continue
			}
			return req, nil
		}
		name, value, ok := strings.Cut(line, "=")
		if !ok || name == "" {
			return nil, ErrMalformedLine
		}
		if _, seen := req[name]; seen {
			continue
		}
		if len(req) >= lim.MaxAttributes {
			return nil, ErrTooManyAttrs
		}
		req[name] = value
	}
}

// readLine reads up to and including "\n", at most budget bytes.
func readLine(r *bufio.Reader, budget int) (string, error) {
	var b strings.Builder
	for {
		if budget <= 0 {
			return b.String(), ErrTooLarge
		}
		c, err := r.ReadByte()
		if err != nil {
			return b.String(), err
		}
		b.WriteByte(c)
		budget--
		if c == '\n' {
			return b.String(), nil
		}
	}
}

// WriteAction writes one reply.
func WriteAction(w io.Writer, action string) error {
	if strings.ContainsAny(action, "\r\n") {
		return fmt.Errorf("policy: action %q has a line break", action)
	}
	_, err := io.WriteString(w, "action="+action+"\n\n")
	return err
}
