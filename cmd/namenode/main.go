package main

import (
	"fmt"
	"os"

	"github.com/sid995/godfs/internal/version"
)

func main() {
	if _, err := fmt.Fprintf(os.Stdout, "godfs namenode %s\n", version.Version); err != nil {
		os.Exit(1)
	}
}
