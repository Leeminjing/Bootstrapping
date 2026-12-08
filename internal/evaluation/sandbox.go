package evaluation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"time"

	"bootstrapping/internal/evidence"
	"bootstrapping/internal/sandbox"
)

type TrialSandbox interface {
	EnsureEnvironment(context.Context, sandbox.Spec) (sandbox.Environment, error)
	ExecuteEnvironment(context.Context, sandbox.Environment, string, sandbox.Request) (sandbox.Result, error)
	ReleaseEnvironment(context.Context, sandbox.Environment) error
}

type bundleStore interface {
	Get(context.Context, string, string) ([]byte, error)
}

type sandboxRunner struct {
	control TrialSandbox
	bundles bundleStore
}

func NewSandboxRunner(control TrialSandbox, bundles bundleStore) Runner {
	return &sandboxRunner{control: control, bundles: bundles}
}

type agentInput struct {
	Input            json.RawMessage `json:"input"`
	Instruction      string          `json:"instruction"`
	Metadata         json.RawMessage `json:"metadata,omitempty"`
	Model            string          `json:"model"`
	ModelOptions     json.RawMessage `json:"model_options,omitempty"`
	HarnessDirectory string          `json:"harness_directory,omitempty"`
}

type verificationInput struct {
	Actual    json.RawMessage `json:"actual"`
	Expected  json.RawMessage `json:"expected"`
	Artifacts []string        `json:"artifacts"`
}

func (r *sandboxRunner) ExecuteTrial(ctx context.Context, execution Execution) (RunResult, error) {
	item := execution.Item
	spec := sandbox.Spec{ProjectID: execution.ProjectID, OwnerID: execution.TrialID, Role: sandbox.Agent,
		Image: item.Task.Image, AgentImage: execution.Agent.Image, Model: execution.Model,
		ModelParameters: execution.ModelOptions, Deadline: execution.Deadline}
	setup, err := r.control.EnsureEnvironment(ctx, spec)
	if err != nil {
		return classifyRuntime(RunResult{}, err, "could not prepare Agent environment")
	}
	input := agentInput{Input: item.Input, Instruction: item.Task.Instruction, Metadata: item.Metadata,
		Model: execution.Model, ModelOptions: execution.ModelOptions}
	files, failure, err := r.workspaceFiles(ctx, execution)
	if err != nil {
		return RunResult{}, err
	}
	if failure != "" {
		return RunResult{Failure: failure}, nil
	}
	var workingDir string
	if execution.Agent.SnapshotRef != "" {
		input.HarnessDirectory = "harness"
		workingDir = "harness"
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return RunResult{}, err
	}
	var out RunResult
	if len(item.Task.Command) > 0 {
		start := time.Now().UTC()
		prepared, err := r.control.ExecuteEnvironment(ctx, setup, "prepare", sandbox.Request{Kind: "prepare",
			Target: "task", Command: item.Task.Command, Input: payload, Files: files, Timeout: execution.Timeout})
		if err != nil {
			return classifyRuntime(out, err, "task preparation interrupted")
		}
		out.recordStep(execution.TrialID, "prepare", "Task preparation", start, prepared, false)
		if prepared.ExitCode != 0 || prepared.Error != "" {
			out.Failure, out.Retryable = summarizeFailure("task preparation failed", prepared.Error), true
			return out, nil
		}
		files = nil
	}
	start := time.Now().UTC()
	agent, err := r.control.ExecuteEnvironment(ctx, setup, "agent", sandbox.Request{Kind: "agent",
		Command: execution.Agent.Command, WorkingDir: workingDir, Input: payload, Files: files,
		ReadFiles: item.Verifier.Artifacts, Timeout: execution.Timeout})
	if err != nil {
		return classifyRuntime(out, err, "Agent execution interrupted")
	}
	out.recordStep(execution.TrialID, "agent", "Agent execution", start, agent, false)
	declared := make(map[string][]byte, len(item.Verifier.Artifacts))
	for _, key := range item.Verifier.Artifacts {
		if file, ok := agent.Files[key]; ok {
			declared[key] = file
			out.Artifacts = append(out.Artifacts, evidence.Artifact{Key: "files/" + key, Data: file})
		}
	}
	if agent.ExitCode != 0 || agent.Error != "" || !json.Valid(agent.Output) {
		out.Failure, out.Retryable = summarizeFailure("Agent execution failed", agent.Error), true
		return out, nil
	}
	out.Output = agent.Output
	verifyPayload, err := json.Marshal(verificationInput{Actual: agent.Output, Expected: item.ExpectedOutput,
		Artifacts: slices.Sorted(maps.Keys(declared))})
	if err != nil {
		return RunResult{}, err
	}
	verifyEnvironment, target := setup, ""
	taskImage, agentImage, verifierImage := item.Task.Image, execution.Agent.Image, item.Verifier.Image
	separate := item.Verifier.Private || (verifierImage != taskImage && verifierImage != agentImage)
	if separate {
		verifyEnvironment, err = r.control.EnsureEnvironment(ctx, sandbox.Spec{ProjectID: execution.ProjectID,
			OwnerID: execution.TrialID, Role: sandbox.Verifier, Image: verifierImage, Deadline: execution.Deadline})
		if err != nil {
			return classifyRuntime(out, err, "could not prepare Verifier environment")
		}
	} else {
		declared = nil
		if verifierImage == taskImage {
			target = "task"
		}
	}
	start = time.Now().UTC()
	verified, err := r.control.ExecuteEnvironment(ctx, verifyEnvironment, "verify", sandbox.Request{
		Kind: "verifier", Target: target, Input: verifyPayload, Command: item.Verifier.Command,
		Files: declared, Timeout: execution.Timeout,
	})
	if err != nil {
		return classifyRuntime(out, err, "Verifier execution interrupted")
	}
	out.recordStep(execution.TrialID, "verifier", "Verifier execution", start, verified, item.Verifier.Private)
	if verified.ExitCode != 0 || verified.Error != "" {
		out.Failure, out.Retryable = "Verifier failed to produce a score", true
		return out, nil
	}
	scores, err := decodeVerification(verified.Output)
	if err != nil {
		out.Failure, out.Retryable = "Verifier output must contain numeric scores", true
		return out, nil
	}
	out.Scores = scores
	return out, nil
}

func decodeVerification(output json.RawMessage) (map[string]float64, error) {
	var report struct {
		Scores map[string]json.RawMessage `json:"scores"`
	}
	if err := json.Unmarshal(output, &report); err != nil {
		return nil, err
	}
	if report.Scores == nil {
		return nil, errors.New("scores are required")
	}
	scores := make(map[string]float64, len(report.Scores))
	for metric, raw := range report.Scores {
		var value *float64
		if err := json.Unmarshal(raw, &value); err == nil && value != nil {
			scores[metric] = *value
		}
	}
	return scores, nil
}

func (r *sandboxRunner) workspaceFiles(ctx context.Context, e Execution) (map[string][]byte, string, error) {
	files := make(map[string][]byte, len(e.Item.Task.InitialFiles))
	for key, file := range e.Item.Task.InitialFiles {
		if !workspacePath(key) {
			return nil, "Task declares an invalid workspace path", nil
		}
		files[key] = []byte(file)
	}
	if e.Agent.SnapshotRef == "" {
		return files, "", nil
	}
	bundle, err := r.bundles.Get(ctx, e.ProjectID, e.Agent.SnapshotRef)
	if err != nil {
		return nil, "", err
	}
	var harness map[string][]byte
	if err := json.Unmarshal(bundle, &harness); err != nil || len(harness) == 0 {
		return nil, "sealed Agent bundle is unreadable", nil
	}
	for key, file := range harness {
		if !workspacePath(key) {
			return nil, "sealed Agent bundle contains an invalid workspace path", nil
		}
		path := "harness/" + key
		if _, exists := files[path]; exists {
			return nil, "sealed Agent bundle collides with a Task file", nil
		}
		files[path] = file
	}
	return files, "", nil
}

func workspacePath(value string) bool {
	return value != "." && fs.ValidPath(value) && !strings.ContainsAny(value, "\\\x00")
}

func classifyRuntime(result RunResult, err error, message string) (RunResult, error) {
	switch {
	case errors.Is(err, sandbox.ErrEnvironmentMissing), errors.Is(err, sandbox.ErrEnvironmentLost),
		errors.Is(err, sandbox.ErrOperationUncertain), errors.Is(err, sandbox.ErrOperationTimeout):
		result.Failure, result.Retryable = summarizeFailure(message, err.Error()), true
		return result, nil
	case errors.Is(err, sandbox.ErrConflict):
		result.Failure = summarizeFailure(message, err.Error())
		return result, nil
	default:
		return RunResult{}, err
	}
}

func (r *sandboxRunner) ReleaseTrial(ctx context.Context, project, trial string) error {
	makeSpec := func(role string) sandbox.Environment {
		return sandbox.EnvironmentFor(sandbox.Spec{ProjectID: project, OwnerID: trial, Role: role})
	}
	return errors.Join(r.control.ReleaseEnvironment(ctx, makeSpec(sandbox.Agent)),
		r.control.ReleaseEnvironment(ctx, makeSpec(sandbox.Verifier)))
}

func (out *RunResult) recordStep(trialID, name, label string, started time.Time, step sandbox.Result, private bool) {
	ended := time.Now().UTC()
	root := trialID + "-" + name
	node := evidence.Observation{ID: root, Kind: name, Name: label, StartTime: started, EndTime: &ended}
	if !private {
		node.Data, _ = json.Marshal(map[string]any{"exit_code": step.ExitCode, "error": step.Error})
	}
	out.Observations = append(out.Observations, node)
	if private {
		return
	}
	for _, log := range []struct{ name, text string }{{"stdout", step.Stdout}, {"stderr", step.Stderr}} {
		if log.text != "" {
			out.Artifacts = append(out.Artifacts, evidence.Artifact{Key: "logs/" + name + "/" + log.name + ".txt",
				ContentType: "text/plain; charset=utf-8", Data: []byte(log.text)})
		}
	}
	out.Observations = append(out.Observations, mapObservations(root, step.Observations, started, ended)...)
}

func mapObservations(root string, runtime []sandbox.Observation, started, ended time.Time) []evidence.Observation {
	indexes := make(map[string]int, len(runtime))
	for i, observed := range runtime {
		if observed.ID != "" {
			if _, found := indexes[observed.ID]; !found {
				indexes[observed.ID] = i
			}
		}
	}
	parents := make([]int, len(runtime))
	for i, observed := range runtime {
		parents[i] = -1
		if parent, exists := indexes[observed.ParentID]; exists {
			parents[i] = parent
		}
	}
	// Some runtimes emit parents only when an instrumented operation exits.
	// Preserve those edges and attach malformed cycles to the step root.
	visited := make([]uint8, len(parents))
	var normalize func(int)
	normalize = func(index int) {
		visited[index] = 1
		parent := parents[index]
		if parent >= 0 {
			switch visited[parent] {
			case 0:
				normalize(parent)
			case 1:
				parents[index] = -1
			}
		}
		visited[index] = 2
	}
	for i := range parents {
		if visited[i] == 0 {
			normalize(i)
		}
	}
	out := make([]evidence.Observation, 0, len(runtime))
	for i, observed := range runtime {
		id := fmt.Sprintf("%s-%d", root, i+1)
		parent := root
		if parents[i] >= 0 {
			parent = fmt.Sprintf("%s-%d", root, parents[i]+1)
		}
		kind, name := observed.Kind, observed.Name
		if strings.TrimSpace(kind) == "" {
			kind = "step"
		}
		if strings.TrimSpace(name) == "" {
			name = kind
		}
		var data json.RawMessage
		if json.Valid(observed.Output) {
			data = observed.Output
		}
		out = append(out, evidence.Observation{ID: id, ParentID: parent, Kind: kind, Name: name,
			StartTime: started, EndTime: &ended, Data: data})
	}
	return out
}
