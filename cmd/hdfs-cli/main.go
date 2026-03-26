package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/sid995/godfs/internal/version"
)

// main is the entry point for the hdfs-cli command-line interface.
// It parses global flags, handles "version" and "block" commands, and prints usage/help.
func main() {
	// Define a global flag for specifying the block data directory.
	blockDataDir := flag.String(
		"block-data-dir",
		"",
		"root directory for block files (overrides GODFS_BLOCK_DATA_DIR)",
	)

	namenodeAddr := flag.String(
		"namenode",
		"",
		"NameNode gRPC address for fs commands (overrides GODFS_NAMENODE)",
	)

	// Customize the usage/help message, including available commands.
	flag.Usage = func() {
		out := flag.CommandLine.Output()
		_, _ = fmt.Fprintf(out, "Usage: %s [options] <command> [args]\n\n", filepath.Base(os.Args[0]))
		_, _ = fmt.Fprintf(out, "Commands:\n")
		_, _ = fmt.Fprintf(out, "  version              print version\n")
		_, _ = fmt.Fprintf(out, "  block put <src>      local disk: store bytes; prints content-addressed block id\n")
		_, _ = fmt.Fprintf(out, "  block get <id> <dst> local disk: write block bytes to dst\n")
		_, _ = fmt.Fprintf(out, "  fs mkdir <path>      cluster: create directory (requires -namenode)\n")
		_, _ = fmt.Fprintf(out, "  fs create <path> [rep]  cluster: create empty file for writing\n")
		_, _ = fmt.Fprintf(out, "  fs put <src> <dst>   cluster: upload local file as one block and complete\n")
		_, _ = fmt.Fprintf(out, "  fs cat <path>        cluster: print file to stdout\n")
		_, _ = fmt.Fprintf(out, "  fs rm <path>         cluster: delete file\n")
		_, _ = fmt.Fprintf(out, "  fs ls <path>         cluster: list directory\n")
		_, _ = fmt.Fprintf(out, "  fs stat <path>       cluster: show metadata\n")
		_, _ = fmt.Fprintf(out, "\nGlobal options must appear before the subcommand.\n\n")
		flag.PrintDefaults()
	}

	flag.Parse()
	args := flag.Args()

	// Require at least one argument (the command).
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}

	// Dispatch on the subcommand.
	switch args[0] {
	case "version":
		// Print version.
		if len(args) != 1 {
			flag.Usage()
			os.Exit(2)
		}
		fmt.Printf("godfs hdfs-cli %s\n", version.Version)
	case "block":
		// Run block subcommands ("put", "get"), using the selected block storage directory.
		root := resolveBlockRoot(*blockDataDir)
		if err := runBlock(args[1:], root); err != nil {
			fmt.Fprintf(os.Stderr, "hdfs-cli: %v\n", err)
			os.Exit(1)
		}
	case "fs":
		nn := resolveNamenode(*namenodeAddr)
		if err := runFS(args[1:], nn); err != nil {
			fmt.Fprintf(os.Stderr, "hdfs-cli: %v\n", err)
			os.Exit(1)
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
}

// resolveBlockRoot determines the root directory for block data.
// Priority: explicit flag, environment variable, then default to "./godfs-data/blocks".
func resolveBlockRoot(flagVal string) string {
	if flagVal != "" {
		return flagVal
	}

	// Use environment variable if set (same semantics as -block-data-dir).
	if v := os.Getenv("GODFS_BLOCK_DATA_DIR"); v != "" {
		return v
	}

	// Default location if neither flag nor env is set.
	return filepath.Join(".", "godfs-data", "blocks")
}

func resolveNamenode(flagVal string) string {
	if flagVal != "" {
		return flagVal
	}
	// If the global flag isn't provided, fall back to environment variable.
	return os.Getenv("GODFS_NAMENODE")
}
