package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"bootstrapping/internal/sandbox"
)

const commandLogLimit = 1 << 20

type boundedBuffer struct {
	buffer   bytes.Buffer
	overflow bool
}

func (b *boundedBuffer) Write(content []byte) (int, error) {
	remain := max(commandLogLimit-b.buffer.Len(), 0)
	b.overflow = b.overflow || len(content) > remain
	_, _ = b.buffer.Write(content[:min(remain, len(content))])
	return len(content), nil
}

func execute(ctx context.Context, workspace string, req sandbox.Request) sandbox.Result {
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return failed(err.Error())
	}
	defer root.Close()
	if err := writeFiles(root, req.Files); err != nil {
		return failed(err.Error())
	}
	result := sandbox.Result{}
	switch req.Kind {
	case "agent", "verifier", "prepare":
		result = runCommand(ctx, workspace, root, req)
	case "files", "snapshot":
	default:
		return failed("unsupported OCI runner operation")
	}
	if ctx.Err() != nil {
		return result
	}
	result.Files, err = readFiles(root, req.ReadFiles, req.Kind == "snapshot")
	if err != nil && result.Error == "" {
		return failed(err.Error())
	}
	return result
}

func runCommand(ctx context.Context, workspace string, root *os.Root, req sandbox.Request) sandbox.Result {
	args := req.Command
	if len(args) == 0 {
		switch req.Kind {
		case "agent":
			args = []string{"/touchstone/agent"}
		case "verifier":
			args = []string{"/touchstone/verify"}
		default:
			return failed("preparation requires a command")
		}
	}
	dir := workspace
	if req.WorkingDir != "" {
		clean, err := relativeName(req.WorkingDir)
		if err != nil {
			return failed(err.Error())
		}
		entry, err := root.Stat(clean)
		if err != nil || !entry.IsDir() {
			return failed("working directory does not exist beneath the workspace")
		}
		dir = filepath.Join(workspace, clean)
	}
	input := req.Input
	if len(input) == 0 {
		input = json.RawMessage("null")
	}
	stdout, stderr := new(boundedBuffer), new(boundedBuffer)
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Dir = dir
	cmd.Env = commandEnvironment(req.Kind == "agent")
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.WaitDelay = 2 * time.Second
	watchProcessGroup(cmd)
	err := cmd.Run()
	stopProcessGroup(cmd)
	result := sandbox.Result{Stdout: cleanLog(stdout.buffer.String()), Stderr: cleanLog(stderr.buffer.String())}
	var exceeded []string
	if stdout.overflow {
		exceeded = append(exceeded, "stdout")
	}
	if stderr.overflow {
		exceeded = append(exceeded, "stderr")
	}
	if err != nil {
		code := 1
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			code = exit.ExitCode()
		}
		result.ExitCode = code
		result.Error = cleanLog(err.Error())
		if ctx.Err() != nil {
			result.Error = ctx.Err().Error()
		}
	}
	if len(exceeded) > 0 {
		if result.ExitCode == 0 {
			result.ExitCode = 1
		}
		overflow := "execution output exceeded the transcript limit on " + strings.Join(exceeded, " and ")
		if result.Error != "" {
			overflow += "\n" + result.Error
		}
		result.Error = overflow
	}
	if result.Error != "" {
		return result
	}
	if req.Kind == "prepare" {
		return result
	}
	data := bytes.TrimSpace(stdout.buffer.Bytes())
	if !json.Valid(data) {
		result.ExitCode = 1
		result.Error = "execution command must emit one JSON result within the output limit"
		return result
	}
	result.Output = append(json.RawMessage(nil), data...)
	if req.Kind == "agent" {
		var envelope struct {
			Output       json.RawMessage       `json:"output"`
			Observations []sandbox.Observation `json:"observations"`
		}
		if json.Unmarshal(data, &envelope) == nil && envelope.Output != nil && envelope.Observations != nil {
			result.Output = envelope.Output
			result.Observations = envelope.Observations
		}
	}
	return result
}

func commandEnvironment(modelAllowed bool) []string {
	var environment []string
	for _, pair := range os.Environ() {
		name, _, ok := strings.Cut(pair, "=")
		if !ok || strings.HasPrefix(name, "RUNNER_") {
			continue
		}
		if !modelAllowed && strings.HasPrefix(name, "MODEL_GATEWAY_") {
			continue
		}
		environment = append(environment, pair)
	}
	return environment
}

func relativeName(path string) (string, error) {
	local := filepath.FromSlash(path)
	if local == "" || local == "." || strings.Contains(path, "\\") || !filepath.IsLocal(local) {
		return "", fmt.Errorf("invalid workspace path %q", path)
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", fmt.Errorf("invalid workspace path %q", path)
		}
	}
	return local, nil
}
