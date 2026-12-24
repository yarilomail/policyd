package main

import (
	"bytes"
	"testing"
)

func TestRunPrintsVersion(t *testing.T) {
	var buf bytes.Buffer
	run(&buf)
	if got, want := buf.String(), "yarilo-policyd "+version+"\n"; got != want {
		t.Fatalf("run() wrote %q, want %q", got, want)
	}
}
