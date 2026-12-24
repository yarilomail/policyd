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
	run(os.Stdout)
}

func run(w io.Writer) {
	fmt.Fprintf(w, "yarilo-policyd %s\n", version)
}
