package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"bootstrapping/internal/sandbox"
)

func TestDeclaredFileRoundTripAndContainment(t *testing.T) {
	workspace := t.TempDir()
	root, err := os.OpenRoot(workspace)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	data := map[string][]byte{"fixtures/input.txt": []byte("task"), "harness/agent.py": []byte("agent")}
	if err := writeFiles(root, data); err != nil {
		t.Fatal(err)
	}
	roundtrip, err := readFiles(root, []string{"fixtures/input.txt"}, false)
	if err != nil || !reflect.DeepEqual(roundtrip, map[string][]byte{"fixtures/input.txt": []byte("task")}) {
		t.Fatalf("wrong declared artifacts: %q, %v", roundtrip, err)
	}
	if _, err := readFiles(root, []string{"../parent"}, false); err == nil {
		t.Fatal("file exchange accepted workspace escape")
	}
	if err := writeFiles(root, map[string][]byte{"fixtures/../overwrite": []byte("outside")}); err == nil {
		t.Fatal("file stage accepted a noncanonical name")
	}
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(workspace, "artifact.txt")); err == nil {
		if _, err := readFiles(root, []string{"artifact.txt"}, false); err == nil {
			t.Fatal("declared artifact followed an external symbolic link")
		}
	} else {
		t.Log("symlink unavailable on this host")
	}
}

func TestCommandEnvironmentExcludesCallbackGrant(t *testing.T) {
	t.Setenv("RUNNER_TOKEN", "callback")
	t.Setenv("MODEL_GATEWAY_TOKEN", "model")
	for _, pair := range commandEnvironment(true) {
		if strings.HasPrefix(pair, "RUNNER_TOKEN=") {
			t.Fatal("agent inherited callback credential")
		}
	}
	for _, pair := range commandEnvironment(false) {
		if strings.HasPrefix(pair, "MODEL_GATEWAY_TOKEN=") || strings.HasPrefix(pair, "RUNNER_TOKEN=") {
			t.Fatal("verifier inherited executor credentials")
		}
	}
}

func TestCommandProtocolRetainsZeroOutput(t *testing.T) {
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TOUCHSTONE_TEST_TOOL", "1")
	workspace := t.TempDir()
	root, err := os.OpenRoot(workspace)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	output := runCommand(context.Background(), workspace, root, sandbox.Request{
		Kind: "agent", Command: []string{program, "-test.run=^TestCommandChild$"},
	})
	if output.Error != "" || string(output.Output) != "0" || len(output.Observations) != 1 {
		t.Fatalf("unexpected command protocol: %+v", output)
	}
}

func TestCommandChild(t *testing.T) {
	switch os.Getenv("TOUCHSTONE_TEST_TOOL") {
	case "1":
		fmt.Print(`{"output":0,"observations":[{"id":"step","name":"Agent","kind":"step"}]}`)
	case "overflow-stdout":
		fmt.Print(strings.Repeat("s", commandLogLimit+1))
	case "overflow-stderr":
		fmt.Fprint(os.Stderr, strings.Repeat("e", commandLogLimit+1))
		fmt.Print(`{"scores":{"valid":0}}`)
	default:
		return
	}
	os.Exit(0)
}

func TestCommandTranscriptOverflowFails(t *testing.T) {
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		kind    string
		channel string
	}{
		{kind: "prepare", channel: "stdout"},
		{kind: "verifier", channel: "stderr"},
	}
	for _, test := range cases {
		t.Run(test.kind, func(t *testing.T) {
			t.Setenv("TOUCHSTONE_TEST_TOOL", "overflow-"+test.channel)
			workspace := t.TempDir()
			root, err := os.OpenRoot(workspace)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			result := runCommand(context.Background(), workspace, root, sandbox.Request{
				Kind: test.kind, Command: []string{program, "-test.run=^TestCommandChild$"},
			})
			if result.ExitCode == 0 || !strings.Contains(result.Error, test.channel) || result.Output != nil {
				t.Fatalf("overflow accepted as a result: exit=%d error=%q output=%q", result.ExitCode, result.Error, result.Output)
			}
			trace := result.Stdout
			if test.channel == "stderr" {
				trace = result.Stderr
			}
			if len(trace) != commandLogLimit {
				t.Fatalf("expected a bounded %s diagnostic, got %d bytes", test.channel, len(trace))
			}
		})
	}
}
