package main

import (
	"bytes"
	"errors"
	"testing"
)

func TestRunPrintsVersion(t *testing.T) {
	var buf bytes.Buffer
	if err := run(&buf); err != nil {
		t.Fatalf("run() = %v, want nil", err)
	}
	if got, want := buf.String(), "yarilo-policyd "+version+"\n"; got != want {
		t.Fatalf("run() wrote %q, want %q", got, want)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("closed") }

func TestRunReportsWriteError(t *testing.T) {
	if err := run(failingWriter{}); err == nil {
		t.Fatal("run() on a failing writer = nil, want the write error")
	}
}
