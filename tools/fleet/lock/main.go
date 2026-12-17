// Command lock holds the shared host lock for a local verification command.
package main

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
)

func acquire(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("expected command")
	}
	f, err := acquire(os.Getenv("LOAD_LOCK"))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	cmd := exec.Command(os.Args[1], os.Args[2:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	return cmd.Run()
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
