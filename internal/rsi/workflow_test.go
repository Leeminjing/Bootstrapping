package rsi

import (
	"context"
	"slices"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestOptimizationWorkflowWaitsForArchiveOrCompletesCancellation(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		cancel   bool
		expected []string
	}{
		{name: "waits for archive", expected: []string{"prepare", "build", "build", "submit", "compare", "compare"}},
		{name: "settles cancellation", cancel: true, expected: []string{"prepare", "build", "build", "submit", "cancel"}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			steps := []string{}
			builds, comparisons := 0, 0
			env.RegisterWorkflowWithOptions(optimizationWorkflow, workflow.RegisterOptions{Name: workflowName})
			env.RegisterActivityWithOptions(func(context.Context, runKey) error {
				steps = append(steps, "prepare")
				return nil
			}, activity.RegisterOptions{Name: activityPrepare})
			env.RegisterActivityWithOptions(func(context.Context, runKey) (bool, error) {
				steps = append(steps, "build")
				builds++
				return builds == 1, nil
			}, activity.RegisterOptions{Name: activityBuild})
			env.RegisterActivityWithOptions(func(context.Context, runKey) error {
				steps = append(steps, "submit")
				if scenario.cancel {
					return workflowError(errCancelled)
				}
				return nil
			}, activity.RegisterOptions{Name: activitySubmit})
			env.RegisterActivityWithOptions(func(context.Context, runKey) (bool, error) {
				steps = append(steps, "compare")
				comparisons++
				return comparisons == 2, nil
			}, activity.RegisterOptions{Name: activityCompare})
			env.RegisterActivityWithOptions(func(context.Context, runKey) error {
				steps = append(steps, "cancel")
				return nil
			}, activity.RegisterOptions{Name: activityCancel})
			env.ExecuteWorkflow(workflowName, workflowInput{Key: runKey{Project: "project", ID: "run"}, BuildSeconds: 60})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(steps, scenario.expected) {
				t.Fatalf("workflow reached %v, want %v", steps, scenario.expected)
			}
		})
	}
}
