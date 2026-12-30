package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/skibish/bunnysync/internal/bunnyclient"
	"github.com/skibish/bunnysync/internal/statetracker"
)

func main() {
	if err := run(os.Stdout, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	os.Exit(0)
}

func run(w io.Writer, args []string) error {
	var (
		cmd      string
		bunnyUri string
		srcPath  string
		endpoint string
		password string
		zoneName string
		dryRun   bool
	)

	fs := flag.NewFlagSet("bunnysync", flag.ExitOnError)
	fs.StringVar(&password, "password", "", "storage password")
	fs.BoolVar(&dryRun, "dry-run", false, "dry run (performs no changes to remote)")

	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "%s\n", heading("NAME:"))
		fmt.Fprintf(fs.Output(), "  %s\n", fs.Name())
		fmt.Fprintln(fs.Output())
		fmt.Fprintf(fs.Output(), "%s\n", heading("DESCRIPTION:"))
		fmt.Fprintf(fs.Output(), "  Manage files on a Bunny storage endpoint.\n")
		fmt.Fprintln(fs.Output())
		fmt.Fprintf(fs.Output(), "%s\n", heading("USAGE:"))
		fmt.Fprintf(fs.Output(), "  %s sync [OPTIONS] <LocalPath> <BunnyUri>\n", fs.Name())
		fmt.Fprintf(fs.Output(), "  %s ls   [OPTIONS] <BunnyUri>\n", fs.Name())
		fmt.Fprintln(fs.Output())
		fmt.Fprintf(fs.Output(), "%s\n", heading("OPTIONS:"))
		fs.PrintDefaults()
	}

	if len(args) > 0 {
		cmd = args[0]
		args = args[1:]
	}
	if cmd == "" {
		return fmt.Errorf("command is required")
	}

	err := fs.Parse(args)
	if err != nil {
		return fmt.Errorf("failed to parse flags: %w", err)
	}

	switch cmd {
	case "ls":
		if len(fs.Args()) >= 2 {
			bunnyUri = fs.Arg(1)
		}
	case "sync":
		if len(fs.Args()) >= 2 {
			srcPath = fs.Arg(1)
		}
		if len(fs.Args()) >= 3 {
			bunnyUri = fs.Arg(2)
		}

		if srcPath == "" {
			return fmt.Errorf("src is required")
		}
	default:
		return fmt.Errorf("unrecognized command")
	}

	if bunnyUri == "" {
		return fmt.Errorf("bunny uri is required")
	}
	if password == "" {
		return fmt.Errorf("password is required")
	}

	endpoint, zoneName = parseUri(bunnyUri)
	if endpoint == "" || zoneName == "" {
		return fmt.Errorf("invalid bunny uri")
	}

	absSrcPath, err := filepath.Abs(srcPath)
	if err != nil {
		return fmt.Errorf("failed to construct absolute path: %w", err)
	}
	if !dirExists(absSrcPath) {
		return fmt.Errorf("%q is not a directory or does not exist", absSrcPath)
	}

	ctx, done := context.WithCancel(context.Background())

	go func() {
		signalChannel := make(chan os.Signal, 1)
		signal.Notify(signalChannel, os.Interrupt, syscall.SIGTERM)

		select {
		case sig := <-signalChannel:
			fmt.Fprintf(w, "received signal: %s\n", sig)
			done()
		case <-ctx.Done():
			fmt.Fprint(w, "closing signal goroutine\n")
			return
		}
	}()

	stateTracker := statetracker.New(
		bunnyclient.New(endpoint, zoneName, password),
		w,
		dryRun,
	)

	err = stateTracker.Initialize(ctx)
	if err != nil {
		return fmt.Errorf("failed to build remote state: %w", err)
	}

	err = stateTracker.Sync(ctx, absSrcPath)
	if err != nil {
		return fmt.Errorf("failed to sync files: %w", err)
	}

	return nil
}

func dirExists(path string) bool {
	stat, err := os.Stat(path)
	return err == nil && stat.IsDir()
}

func parseUri(uri string) (string, string) {
	url, err := url.Parse(uri)
	if err != nil {
		return "", ""
	}
	return url.Host, url.Path
}

func heading(text string) string {
	return fmt.Sprintf("\x1B[1;36m%s\x1B[22;39m", text)
}
