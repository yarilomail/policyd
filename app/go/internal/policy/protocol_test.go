package policy

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

var lim = Limits{MaxBytes: 4096, MaxAttributes: 40}

func read(s string, l Limits) (Request, error) {
	return ReadRequest(bufio.NewReader(strings.NewReader(s)), l)
}

func TestReadsOneRequest(t *testing.T) {
	req, err := read("request=smtpd_access_policy\nprotocol_state=RCPT\nsasl_username=a@b.c\n\n", lim)
	if err != nil {
		t.Fatal(err)
	}
	if req["protocol_state"] != "RCPT" || req["sasl_username"] != "a@b.c" || len(req) != 3 {
		t.Fatalf("got %v", req)
	}
}

func TestRequestsOnOneConnection(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("a=1\n\nb=2\r\n\r\n"))
	first, err := ReadRequest(r, lim)
	if err != nil || first["a"] != "1" {
		t.Fatalf("first = %v, %v", first, err)
	}
	second, err := ReadRequest(r, lim)
	if err != nil || second["b"] != "2" {
		t.Fatalf("second = %v, %v", second, err)
	}
	if _, err := ReadRequest(r, lim); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last request = %v, want io.EOF", err)
	}
}

func TestRepeatedNameKeepsFirstValue(t *testing.T) {
	req, err := read("recipient=a@x\nrecipient=b@x\n\n", lim)
	if err != nil || req["recipient"] != "a@x" {
		t.Fatalf("got %v, %v", req, err)
	}
}

func TestEmptyValueAndEqualsInValue(t *testing.T) {
	req, err := read("sasl_username=\nccert_subject=a=b\n\n", lim)
	if err != nil || req["sasl_username"] != "" || req["ccert_subject"] != "a=b" {
		t.Fatalf("got %v, %v", req, err)
	}
}

func TestBounds(t *testing.T) {
	small := Limits{MaxBytes: 32, MaxAttributes: 2}
	for _, tc := range []struct {
		name, in string
		want     error
	}{
		{"exactly max bytes", "a=" + strings.Repeat("x", 28) + "\n\n", nil},
		{"one byte over max bytes", "a=" + strings.Repeat("x", 29) + "\n\n", ErrTooLarge},
		{"one long line without newline", strings.Repeat("x", 100), ErrTooLarge},
		{"max attributes", "a=1\nb=2\n\n", nil},
		{"one attribute over", "a=1\nb=2\nc=3\n\n", ErrTooManyAttrs},
		{"repeat does not count", "a=1\na=2\nb=2\n\n", nil},
		{"line without =", "garbage\n\n", ErrMalformedLine},
		{"empty name", "=x\n\n", ErrMalformedLine},
		{"closed inside a request", "a=1\nb=", ErrTruncated},
		{"closed after a line", "a=1\n", ErrTruncated},
		{"nothing", "", io.EOF},
	} {
		_, err := read(tc.in, small)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestBlankLinesBeforeARequestAreSkipped(t *testing.T) {
	req, err := read("\n\na=1\n\n", lim)
	if err != nil || req["a"] != "1" {
		t.Fatalf("got %v, %v", req, err)
	}
}

func TestWriteAction(t *testing.T) {
	var b bytes.Buffer
	if err := WriteAction(&b, "450 4.7.1 later"); err != nil {
		t.Fatal(err)
	}
	if b.String() != "action=450 4.7.1 later\n\n" {
		t.Fatalf("wrote %q", b.String())
	}
	if err := WriteAction(&b, "DUNNO\nx=1"); err == nil {
		t.Fatal("an action with a line break was written")
	}
}
