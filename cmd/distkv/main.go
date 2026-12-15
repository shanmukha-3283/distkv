// Command distkv is the distkv node binary.
//
// At milestone M0 this is only a placeholder. Storage, networking, and
// command-line flags arrive in later milestones.
package main

import (
	"fmt"
	"io"
	"os"
)

const banner = "distkv: scaffold (M0), node not implemented yet"

func main() {
	os.Exit(run(os.Stdout))
}

func run(stdout io.Writer) int {
	if _, err := fmt.Fprintln(stdout, banner); err != nil {
		return 1
	}
	return 0
}
