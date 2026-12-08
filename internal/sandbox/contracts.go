package sandbox

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

const (
	Agent     = "agent"
	Verifier  = "verifier"
	Optimizer = "optimizer"

	MaxMessageBytes = 32 << 20
	maxPayloadBytes = MaxMessageBytes - (64 << 10)
)

var (
	ErrEnvironmentMissing = errors.New("sandbox environment does not exist")
	ErrEnvironmentLost    = errors.New("sandbox environment is no longer running")
	ErrOperationUncertain = errors.New("sandbox operation cannot be safely replayed")
	ErrOperationTimeout   = errors.New("sandbox operation expired before claim")
	ErrUnauthorized       = errors.New("sandbox execution credentials do not grant access")
	ErrConflict           = errors.New("sandbox stable identity was reused with different input")
)

type Config struct {
	Namespace        string
	RuntimeClassName string
	NodeSelector     map[string]string
	ImagePullSecret  string
	RunnerImageRef   string
	CallbackAddr     string
	TLSCAFile        string
	GatewayURL       string
}

// Spec is frozen for the lifetime of one attempt or candidate build session.
type Spec struct {
	ProjectID       string          `json:"project_id"`
	OwnerID         string          `json:"owner_id"`
	Role            string          `json:"role"`
	Image           string          `json:"image,omitempty"`
	AgentImage      string          `json:"agent_image,omitempty"`
	Model           string          `json:"model,omitempty"`
	ModelParameters json.RawMessage `json:"model_parameters,omitempty"`
	MaxOutputTokens int             `json:"max_output_tokens,omitempty"`
	Deadline        time.Time       `json:"deadline"`
}

// Environment contains the durable public handle. The Pod credential is not
// exposed to callers of the control plane or persisted in their state.
type Environment struct {
	ID        string `json:"environment_id"`
	ProjectID string `json:"project_id"`
	OwnerID   string `json:"owner_id"`
	Role      string `json:"role"`
}

// EnvironmentFor reconstructs the handle for cleanup without starting a Pod.
func EnvironmentFor(spec Spec) Environment {
	data, _ := json.Marshal([3]string{spec.ProjectID, spec.OwnerID, spec.Role})
	sum := sha256.Sum256(data)
	return Environment{
		ID:        "ts-" + hex.EncodeToString(sum[:28]),
		ProjectID: spec.ProjectID,
		OwnerID:   spec.OwnerID,
		Role:      spec.Role,
	}
}

type Request struct {
	Kind       string            `json:"kind"`
	Target     string            `json:"target,omitempty"`
	Command    []string          `json:"command,omitempty"`
	WorkingDir string            `json:"working_dir,omitempty"`
	Input      json.RawMessage   `json:"input,omitempty"`
	Files      map[string][]byte `json:"files,omitempty"`
	ReadFiles  []string          `json:"read_files,omitempty"`
	Code       string            `json:"code,omitempty"`
	CellNo     int               `json:"cell_no,omitempty"`
	Timeout    time.Duration     `json:"-"`
}

type wireRequest struct {
	Request
	TimeoutMillis int64 `json:"timeout_ms"`
}

type Observation struct {
	ID       string          `json:"id"`
	ParentID string          `json:"parent_id,omitempty"`
	Name     string          `json:"name"`
	Kind     string          `json:"kind"`
	Output   json.RawMessage `json:"output,omitempty"`
}

type Result struct {
	Output       json.RawMessage   `json:"output,omitempty"`
	Files        map[string][]byte `json:"files,omitempty"`
	Observations []Observation     `json:"observations,omitempty"`
	Stdout       string            `json:"stdout,omitempty"`
	Stderr       string            `json:"stderr,omitempty"`
	Error        string            `json:"error,omitempty"`
	Recoverable  bool              `json:"recoverable,omitempty"`
	ExitCode     int               `json:"exit_code,omitempty"`
}
