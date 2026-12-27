package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
)

func init() {
	registerSubcommand("registry", "Print the resolved RETCON_REGISTRY JSON array from retcon.yaml.", runRegistry)
}

type registryArgs struct {
	file string
}

func parseRegistryArgs(args []string) (*registryArgs, error) {
	fs := flag.NewFlagSet("retcon registry", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var fileFlag string
	fs.StringVar(&fileFlag, "f", "", "path to retcon.yaml manifest")
	fs.StringVar(&fileFlag, "file", "", "path to retcon.yaml manifest")

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional argument(s): %s", strings.Join(fs.Args(), " "))
	}
	fileFlag = strings.TrimSpace(fileFlag)
	if fileFlag == "" {
		return nil, errors.New("registry requires -f <retcon.yaml>")
	}
	return &registryArgs{file: fileFlag}, nil
}

func runRegistry(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	parsed, err := parseRegistryArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "retcon registry: %v\n", err)
		return 2
	}

	cfg, err := config.LoadFile(parsed.file, getenv)
	if err != nil {
		fmt.Fprintf(stderr, "retcon registry: %v\n", err)
		return 1
	}

	out, err := config.FormatRegistryJSON(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "retcon registry: %v\n", err)
		return 1
	}
	if _, err := stdout.Write(out); err != nil {
		fmt.Fprintf(stderr, "retcon registry: write stdout: %v\n", err)
		return 1
	}
	return 0
}
