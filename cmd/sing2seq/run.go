package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

type RunCmd struct {
	Pipe
	collectFlags
	Collect         bool
	SingBox         string
	Config          []string
	ConfigDirectory []string
	Directory       string
	stopping        atomic.Bool
}

func (o *RunCmd) Run(args []string) {
	if code := o.run(args); code != 0 {
		os.Exit(code)
	}
}

func (o *RunCmd) run(args []string) int {
	var paths configPaths
	if o.Timestamp || o.Collect {
		var err error
		paths, err = o.paths(args)
		if err != nil {
			fmt.Fprintln(os.Stderr, "FATAL", err)
			return 1
		}
	}
	runArgs, cleanup, err := o.buildRunArgs(args, paths)
	if err != nil {
		fmt.Fprintln(os.Stderr, "FATAL", err)
		return 1
	}
	defer cleanup()
	cmd := exec.Command(o.SingBox, runArgs...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	var stdin []byte
	collect := o.Collect && !paths.help
	if collect {
		o.prepare()
		stdin, err = readStdin(paths.files)
		if err != nil {
			fmt.Fprintln(os.Stderr, "FATAL", err)
			return 1
		}
		if stdin != nil {
			cmd.Stdin = bytes.NewReader(stdin)
		}
	}

	pr, pw := io.Pipe()
	cmd.Stderr = io.MultiWriter(os.Stderr, pw)
	if err = cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "FATAL failed to start", o.SingBox, err)
		return 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)
	reload := make(chan struct{}, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case sig := <-sigCh:
				if sig == os.Interrupt || sig == syscall.SIGTERM {
					// Keep consuming final events until the child closes the stream.
					o.stopping.Store(true)
				}
				_ = cmd.Process.Signal(sig)
				if sig == syscall.SIGHUP {
					select {
					case reload <- struct{}{}:
					default:
					}
				}
			}
		}
	}()
	done := make(chan struct{})
	if collect {
		go func() {
			defer close(done)
			for ctx.Err() == nil && !o.stopping.Load() {
				if err := o.collect(ctx, args, stdin, reload); err != nil {
					fmt.Fprintln(os.Stderr, "traffic collection:", err)
					select {
					case <-ctx.Done():
						return
					case <-reload:
					case <-time.After(30 * time.Second):
					}
				}
			}
		}()
	} else {
		close(done)
	}
	waitErr := make(chan error, 1)
	go func() { waitErr <- cmd.Wait(); _ = pw.Close() }()
	_ = o.Pipe.Run(pr)
	_ = pr.Close()
	err = <-waitErr
	cancel()
	<-done
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "ERROR", o.SingBox, "exited:", err)
		return 1
	}
	return 0
}

func (o *RunCmd) buildRunArgs(args []string, paths configPaths) ([]string, func(), error) {
	runArgs := []string{"run"}
	cleanup := func() {}
	if o.Timestamp && !paths.help {
		if len(paths.files)+len(paths.dirs) == 0 {
			runArgs = append(runArgs, "-c", "config.json")
		}
		f, err := os.CreateTemp("", "sing2seq-timestamp-*.json")
		if err != nil {
			return nil, nil, err
		}
		cleanup = func() { _ = os.Remove(f.Name()) }
		_, writeErr := f.WriteString(`{"log":{"timestamp":true}}`)
		if err = errors.Join(writeErr, f.Close()); err != nil {
			cleanup()
			return nil, nil, err
		}
		runArgs = append(runArgs, "-c", f.Name())
	}
	for _, c := range o.Config {
		runArgs = append(runArgs, "-c", c)
	}
	for _, c := range o.ConfigDirectory {
		runArgs = append(runArgs, "-C", c)
	}
	if o.Directory != "" {
		runArgs = append(runArgs, "-D", o.Directory)
	}
	if o.DisableColor {
		runArgs = append(runArgs, "--disable-color")
	}
	return append(runArgs, args...), cleanup, nil
}
