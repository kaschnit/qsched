package kubetest

import (
	"context"
	_ "embed"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcwait "github.com/testcontainers/testcontainers-go/wait"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
)

// DefaultKWOKClusterImage is the all-in-one KWOK cluster image (etcd + apiserver + controller-manager + kwok).
const DefaultKWOKClusterImage = "registry.k8s.io/kwok/cluster:v0.8.0-k8s.v1.36.1"

//go:embed kwok_stage_pod_resize.yaml
var kwokPodResizeStageYAML string

const kwokctlConfigYAML = `kind: KwokctlConfiguration
apiVersion: config.kwok.x-k8s.io/v1alpha1
componentsPatches:
- name: kwok-controller
  extraArgs:
  - key: config
    value: /etc/kwok/pod-resize.yaml
`

// Cluster represents a running test Kubernetes cluster.
type Cluster struct {
	restCfg *rest.Config
}

// StartKWOKCluster starts a containerized KWOK cluster via testcontainers, installs the scheduler CRDs,
// and registers automatic container cleanup with tb.Cleanup.
func StartKWOKCluster(tb testing.TB) *Cluster {
	tb.Helper()

	ctx := tb.Context()

	ctr, err := testcontainers.Run(
		ctx,
		DefaultKWOKClusterImage,
		testcontainers.WithExposedPorts("8080/tcp"),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				Reader:            strings.NewReader(kwokctlConfigYAML),
				ContainerFilePath: "/etc/kwok/kwokctl.yaml",
				FileMode:          0o644,
			},
			testcontainers.ContainerFile{
				Reader:            strings.NewReader(kwokPodResizeStageYAML),
				ContainerFilePath: "/etc/kwok/pod-resize.yaml",
				FileMode:          0o644,
			},
		),
		testcontainers.WithCmd("--config", "/etc/kwok/kwokctl.yaml"),
		testcontainers.WithWaitStrategy(
			tcwait.ForHTTP("/readyz").
				WithPort("8080/tcp").
				WithStartupTimeout(60*time.Second),
		),
	)
	testcontainers.CleanupContainer(tb, ctr)
	tb.Cleanup(func() {
		if !tb.Failed() || ctr == nil {
			return
		}
		logCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rc, logErr := ctr.Logs(logCtx)
		if logErr != nil {
			tb.Logf("failed to fetch KWOK container logs: %v", logErr)
			return
		}
		defer func() { _ = rc.Close() }()
		const maxLogBytes = 32 * 1024
		raw, readErr := io.ReadAll(rc)
		if readErr != nil {
			tb.Logf("failed to read KWOK container logs: %v", readErr)
			return
		}
		if len(raw) > maxLogBytes {
			raw = raw[len(raw)-maxLogBytes:]
		}
		tb.Logf("KWOK container logs (tail):\n%s", string(raw))
	})
	require.NoError(tb, err, "failed to start KWOK cluster container")

	endpoint, err := ctr.PortEndpoint(ctx, "8080/tcp", "http")
	require.NoError(tb, err, "failed to resolve KWOK cluster API endpoint")

	restCfg := &rest.Config{
		Host:  endpoint,
		QPS:   100,
		Burst: 200,
	}

	installCRDs(tb, ctx, restCfg)

	return &Cluster{
		restCfg: restCfg,
	}
}

// StartEnvTestCluster starts an in-process envtest apiserver+etcd with the scheduler CRDs installed,
// and registers automatic shutdown with tb.Cleanup.
func StartEnvTestCluster(tb testing.TB) *Cluster {
	tb.Helper()

	env := &envtest.Environment{
		CRDInstallOptions: envtest.CRDInstallOptions{
			Paths: []string{queueCRDPath(tb)},
		},
	}

	cfg, err := env.Start()
	require.NoError(tb, err, "failed to start envtest")
	tb.Cleanup(func() {
		require.NoError(tb, env.Stop(), "failed to stop envtest")
	})

	restCfg := rest.CopyConfig(cfg)
	restCfg.QPS = -1
	restCfg.Burst = 10000

	return &Cluster{
		restCfg: restCfg,
	}
}

// RESTConfig returns a copy of the cluster's Kubernetes client REST config.
func (c *Cluster) RESTConfig() *rest.Config {
	return rest.CopyConfig(c.restCfg)
}

func queueCRDPath(tb testing.TB) string {
	tb.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	require.True(tb, ok, "failed to locate repository root")

	rootDir := filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(thisFile))))
	return filepath.Join(rootDir, "charts", "qsched", "templates", "scheduling.qsched.io_queues.yaml")
}

func installCRDs(tb testing.TB, ctx context.Context, restCfg *rest.Config) {
	tb.Helper()

	rawYAML, err := os.ReadFile(queueCRDPath(tb))
	require.NoError(tb, err, "failed to read Queue CRD manifest")

	var crd apiextensionsv1.CustomResourceDefinition
	err = yaml.Unmarshal(rawYAML, &crd)
	require.NoError(tb, err, "failed to unmarshal Queue CRD manifest")

	extClient, err := apiextensionsclient.NewForConfig(restCfg)
	require.NoError(tb, err, "failed to create apiextensions clientset")

	_, err = extClient.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &crd, metav1.CreateOptions{})
	require.NoError(tb, err, "failed to create Queue CRD")

	err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 15*time.Second, true,
		func(ctx context.Context) (bool, error) {
			got, err := extClient.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crd.Name, metav1.GetOptions{})
			if err != nil {
				return false, fmt.Errorf("getting CRD %s: %w", crd.Name, err)
			}
			for _, cond := range got.Status.Conditions {
				if cond.Type == apiextensionsv1.Established && cond.Status == apiextensionsv1.ConditionTrue {
					return true, nil
				}
			}
			return false, nil
		})
	require.NoError(tb, err, "Queue CRD did not become Established")
}
