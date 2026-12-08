//go:build !linux

package main

import (
	"errors"
	"os"
	"os/exec"
)

func disableProcessDump() error {
	return errors.New("the OCI runner requires Linux")
}

func watchProcessGroup(*exec.Cmd) {}

func stopProcessGroup(*exec.Cmd) {}

func openNonblocking(root *os.Root, path string) (*os.File, error) {
	return root.Open(path)
}
