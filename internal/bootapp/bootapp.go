package bootapp

import (
	"bootstrapping/internal/app"
	"bootstrapping/internal/rsi"
)

func Assemble(base app.Modules) app.Optimization {
	var builds rsi.BuildRuntime
	var optimizer rsi.Optimizer
	if base.Sandbox != nil {
		builds = base.Sandbox
	}
	if base.Gateway != nil {
		optimizer = base.Gateway
	}
	return rsi.New(base.DB, base.Evaluation, base.Catalog, base.Blobs, builds, optimizer, base.Temporal, base.OptimizationQueue)
}
