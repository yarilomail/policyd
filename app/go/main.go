// yarilo-policyd is a Postfix policy service that limits the mail a mailbox
// sends and receives in one clock hour. This is the skeleton: it prints its
// version and exits.
package main

import (
	"fmt"
	"io"
	"os"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "yarilo-policyd:", err)
		os.Exit(1)
	}
}

func run(w io.Writer) error {
	_, err := fmt.Fprintf(w, "yarilo-policyd %s\n", version)
	return err
}
