package sandbox

import (
	"math"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	runUser         int64 = 10001
	workspacePath         = "/workspace"
	runnerMount           = "/runner"
	installedRunner       = "/runner/oci-runner"
	runnerBinary          = "/touchstone/oci-runner"
)

func pointer[T any](value T) *T {
	return &value
}

func restricted() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsNonRoot:             pointer(true),
		RunAsUser:                pointer(runUser),
		RunAsGroup:               pointer(runUser),
		AllowPrivilegeEscalation: pointer(false),
		ReadOnlyRootFilesystem:   pointer(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
}

func (c *Controller) pod(row environmentRow, spec Spec) *corev1.Pod {
	seconds := max(int64(1), int64(math.Ceil(time.Until(spec.Deadline).Seconds())))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      row.ID,
			Namespace: c.cfg.Namespace,
			Labels: map[string]string{
				applicationLabel: "bootstrapping-sandbox",
				environmentLabel: strings.TrimPrefix(row.ID, "ts-"),
				roleLabel:        row.Role,
			},
			Annotations: map[string]string{podUIDAnnotation: row.ID},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName:             pointer(c.cfg.RuntimeClassName),
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: pointer(false),
			EnableServiceLinks:           pointer(false),
			ShareProcessNamespace:        pointer(false),
			DNSConfig: &corev1.PodDNSConfig{
				Options: []corev1.PodDNSConfigOption{{Name: "ndots", Value: pointer("1")}},
			},
			ActiveDeadlineSeconds:         &seconds,
			TerminationGracePeriodSeconds: pointer(int64(5)),
			NodeSelector:                  c.cfg.NodeSelector,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: pointer(true),
				RunAsUser:    pointer(runUser),
				RunAsGroup:   pointer(runUser),
				FSGroup:      pointer(runUser),
				SeccompProfile: &corev1.SeccompProfile{
					Type: corev1.SeccompProfileTypeRuntimeDefault,
				},
			},
			Volumes: []corev1.Volume{
				emptyDir("workspace", "1Gi"),
				emptyDir("runner-tmp", "256Mi"),
			},
		},
	}
	if value := c.cfg.NodeSelector["bootstrapping.io/node"]; value != "" {
		pod.Spec.Tolerations = []corev1.Toleration{{
			Key: "bootstrapping.io/node", Operator: corev1.TolerationOpEqual,
			Value: value, Effect: corev1.TaintEffectNoSchedule,
		}}
	}
	if c.cfg.ImagePullSecret != "" {
		pod.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: c.cfg.ImagePullSecret}}
	}
	if row.Role == Optimizer {
		pod.Spec.Containers = []corev1.Container{c.container(row, spec, executorOptimize, c.cfg.RunnerImageRef, row.primaryToken)}
		return pod
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, emptyDir("runner-program", "64Mi"))
	pod.Spec.InitContainers = []corev1.Container{{
		Name:            "install-runner",
		Image:           c.cfg.RunnerImageRef,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         []string{runnerBinary, "install", installedRunner},
		SecurityContext: restricted(),
		VolumeMounts:    []corev1.VolumeMount{{Name: "runner-program", MountPath: runnerMount}},
	}}
	taskToken := row.primaryToken
	if row.primaryExecutor == executorAgent {
		taskToken = row.taskToken
	}
	pod.Spec.Containers = []corev1.Container{c.container(row, spec, executorTask, spec.Image, taskToken)}
	if row.primaryExecutor == executorAgent {
		pod.Spec.Containers = append(pod.Spec.Containers, c.container(row, spec, executorAgent, spec.AgentImage, row.primaryToken))
	}
	return pod
}

func emptyDir(name, size string) corev1.Volume {
	limit := resource.MustParse(size)
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &limit},
		},
	}
}

func (c *Controller) container(row environmentRow, spec Spec, executor, image, token string) corev1.Container {
	container := corev1.Container{
		Name:            executor,
		Image:           image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		SecurityContext: restricted(),
		WorkingDir:      workspacePath,
		Env: []corev1.EnvVar{
			{Name: "HOME", Value: "/tmp"},
			{Name: "RUNNER_WORKSPACE", Value: workspacePath},
			{Name: "RUNNER_CALLBACK_ADDR", Value: c.cfg.CallbackAddr},
			{Name: "RUNNER_TLS_CA_PEM", Value: c.ca},
			{Name: "RUNNER_ENVIRONMENT_ID", Value: row.ID},
			{Name: "RUNNER_TOKEN", Value: token},
			{Name: "RUNNER_EXECUTOR", Value: executor},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "workspace", MountPath: workspacePath},
			{Name: "runner-tmp", MountPath: "/tmp"},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("250m"),
				corev1.ResourceMemory: resource.MustParse("256Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("2"),
				corev1.ResourceMemory:           resource.MustParse("2Gi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("2Gi"),
			},
		},
	}
	if row.Role != Verifier && row.primaryExecutor == executor && spec.Model != "" {
		container.Env = append(container.Env,
			corev1.EnvVar{Name: "MODEL_GATEWAY_URL", Value: c.cfg.GatewayURL},
			corev1.EnvVar{Name: "MODEL_GATEWAY_TOKEN", Value: row.modelToken},
			corev1.EnvVar{Name: "MODEL_GATEWAY_ENVIRONMENT_ID", Value: row.ID},
			corev1.EnvVar{Name: "MODEL_GATEWAY_MODEL", Value: spec.Model},
			corev1.EnvVar{Name: "MODEL_GATEWAY_CA_PEM", Value: c.ca},
		)
	}
	if executor != executorOptimize {
		container.Command = []string{installedRunner}
		container.VolumeMounts = append(container.VolumeMounts,
			corev1.VolumeMount{Name: "runner-program", MountPath: runnerMount, ReadOnly: true})
	}
	return container
}
