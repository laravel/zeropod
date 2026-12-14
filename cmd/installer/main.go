package main

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"path"
	"path/filepath"
	goruntime "runtime"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/cmd/containerd/server/config"
	"github.com/coreos/go-systemd/v22/dbus"
	nodev1 "github.com/laravel/zeropod/api/node/v1"
	v1 "github.com/laravel/zeropod/api/shim/v1"
	"github.com/laravel/zeropod/manager/node"
	"github.com/pelletier/go-toml/v2"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
)

var (
	criuImage              = flag.String("criu-image", "docker.io/laravelphp/zeropod-criu:v4.2.1", "criu image to use.")
	runtime                = flag.String("runtime", "containerd", "specifies which runtime to configure. containerd/k3s/rke2")
	hostOptPath            = flag.String("host-opt-path", defaultOptPath, "path where zeropod binaries are stored on the host")
	uninstall              = flag.Bool("uninstall", false, "uninstalls zeropod by cleaning up all the files the installer created")
	installTimeout         = flag.Duration("timeout", time.Minute, "duration the installer waits for the installation to complete")
	versionFlag            = flag.Bool("version", false, "output version and exit")
	trackerIgnoreLocalhost = flag.Bool("tracker-ignore-localhost", v1.DefaultTrackerIgnoreLocalhost, "set to ignore traffic from localhost in socket tracker")
	capacityRequest        = flag.Bool("capacity-request", v1.DefaultCapacityRequest, "enable shim to make a capacity request before restoring")
	forwardConnectTimeout  = flag.Duration("forward-connect-timeout", time.Duration(v1.DefaultForwardConnectTimeout), "configures the connect timeout used for forwarding")
	reuseportActivator     = flag.Bool("reuseport-activator", v1.DefaultReuseportActivator, "enable the new reuseport activator")
	crTimeout              = flag.Duration("cr-timeout", time.Duration(v1.DefaultCheckpointRestoreTimeout), "configures the checkpoint/restore timeout")
	//lint:ignore U1000 kept for compatibility
	probeBinaryName = flag.String("probe-binary-name", v1.DefaultProbeBinaryName, "Deprecated: this is no longer used, flag will be removed in future release")

	version   = ""
	revision  = ""
	goVersion = goruntime.Version()
)

type containerRuntime string

const (
	runtimeContainerd containerRuntime = "containerd"
	runtimeRKE2       containerRuntime = "rke2"
	runtimeK3S        containerRuntime = "k3s"

	hostRoot                    = "/host"
	binPath                     = "bin/"
	criuConfigFile              = "/etc/criu/default.conf"
	buildPath                   = "/build/"
	shimBinaryName              = "containerd-shim-zeropod-v2"
	runtimePath                 = buildPath + shimBinaryName
	defaultContainerdConfigPath = "/etc/containerd/config.toml"
	containerdSock              = "/run/containerd/containerd.sock"
	configBackupSuffix          = ".original"
	templateSuffix              = ".tmpl"
	caSecretName                = "ca-cert"
	caNextCertKey               = "next.crt"
	caNextKeyKey                = "next.key"
	caBundleKey                 = "ca-bundle.crt"
	caNextBefore                = 365 * 24 * time.Hour
	caPromoteBefore             = 182 * 24 * time.Hour
	criuConfig                  = `tcp-close
skip-in-flight
network-lock skip
`
	defaultOptPath    = "/opt/zeropod"
	containerdOptKey  = "io.containerd.internal.v1.opt"
	zeropodRuntimeKey = "containerd.runtimes.zeropod"
	optPlugin         = `
[plugins."io.containerd.internal.v1.opt"]
  path = "%s"
`
	zeropodTomlName = "runtime_zeropod.toml"
	runtimeConfigV3 = `version = 3

[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.zeropod]
  runtime_type = "io.containerd.runc.v2"
  runtime_path = "%s/bin/containerd-shim-zeropod-v2"
  %s

  [plugins."io.containerd.cri.v1.runtime".containerd.runtimes.zeropod.options]
    # use the same cgroup driver as the default runtime
    SystemdCgroup = %t
`
	configVersion2 = "version = 2"
	runtimeConfig  = `
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.zeropod]
  runtime_type = "io.containerd.runc.v2"
  runtime_path = "%s/bin/containerd-shim-zeropod-v2"
  %s

  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.zeropod.options]
    # use the same cgroup driver as the default runtime
    SystemdCgroup = %t
`
)

func init() {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return
	}

	if version == "" {
		version = info.Main.Version
	}

	for _, kv := range info.Settings {
		switch kv.Key {
		case "vcs.revision":
			revision = kv.Value
		}
	}
}

func main() {
	flag.Parse()

	if *versionFlag {
		printVersion()
		os.Exit(0)
	}
	log.Printf("starting installer version=%s revision=%s go=%s", version, revision, goVersion)

	client, err := inClusterClient()
	if err != nil {
		log.Fatalf("unable to create in-cluster client: %s", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *installTimeout)
	defer cancel()

	if *uninstall {
		if err := runUninstall(ctx, client, containerRuntime(*runtime)); err != nil {
			log.Fatalf("error uninstalling zeropod: %s", err)
		}

		log.Println("uninstaller completed")
		os.Exit(0)
	}

	if err := installCriu(ctx); err != nil {
		log.Fatalf("error installing criu: %s", err)
	}

	log.Printf("installed criu binaries from %s", *criuImage)

	if err := installRuntime(ctx, containerRuntime(*runtime)); err != nil {
		log.Fatalf("error installing runtime: %s", err)
	}

	log.Println("installed runtime")

	if err := loadTLSCA(ctx, client); err != nil {
		log.Fatalf("error loading TLS CA certificate: %s", err)
	}

	log.Println("installed ca cert")

	log.Println("installer completed")
}

func printVersion() {
	fmt.Printf("%s:\n", filepath.Base(os.Args[0]))
	fmt.Println("  Version: ", version)
	fmt.Println("  Revision:", revision)
	fmt.Println("  Go version:", goVersion)
	fmt.Println("")
}

func installCriu(ctx context.Context) error {
	client, err := containerd.New(containerdSock, containerd.WithDefaultNamespace("k8s"))
	if err != nil {
		return err
	}

	image, err := client.Pull(ctx, *criuImage)
	if err != nil {
		return err
	}

	if err := client.Install(
		ctx, image, containerd.WithInstallLibs,
		containerd.WithInstallReplace,
		containerd.WithInstallPath(optPath(ctx, containerRuntime(*runtime))),
	); err != nil {
		return err
	}

	// write the criu config
	if err := os.MkdirAll(path.Dir(criuConfigFile), os.ModePerm); err != nil {
		return err
	}

	if err := os.WriteFile(criuConfigFile, []byte(criuConfig), 0644); err != nil {
		return err
	}

	return nil
}

func installRuntime(ctx context.Context, runtime containerRuntime) error {
	log.Printf("installing runtime for %s", runtime)

	conn, err := dbus.NewSystemdConnectionContext(ctx)
	if err != nil {
		return fmt.Errorf("unable to connect to dbus: %w", err)
	}

	opt := optPath(ctx, runtime)
	// note that if the shim binary already exists, we simply switch it out with
	// the new one but existing zeropods will have to be deleted to use the
	// updated shim.
	shimDest := filepath.Join(opt, binPath, shimBinaryName)
	if err := os.Remove(shimDest); err != nil {
		log.Printf("unable to remove shim binary, continuing with install: %s", err)
	}

	shim, err := os.ReadFile(runtimePath)
	if err != nil {
		return fmt.Errorf("unable to read shim file: %w", err)
	}

	if err := os.WriteFile(shimDest, shim, 0755); err != nil {
		return fmt.Errorf("unable to write shim file: %w", err)
	}

	netinfoDest := filepath.Join(opt, binPath, nodev1.NetinfoBinary)
	if err := os.Remove(netinfoDest); err != nil {
		log.Printf("unable to remove netinfo binary, continuing with install: %s", err)
	}

	netinfo, err := os.ReadFile(filepath.Join(buildPath, nodev1.NetinfoBinary))
	if err != nil {
		return fmt.Errorf("unable to read netinfo file: %w", err)
	}

	if err := os.WriteFile(netinfoDest, netinfo, 0755); err != nil {
		return fmt.Errorf("unable to write netinfo file: %w", err)
	}

	cfg, err := v1.Load(opt)
	if err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("loading config: %w", err)
		}
		log.Printf("existing config not found, creating from scratch")
		cfg = &v1.Config{}
	}
	cfg.TrackerIgnoreLocalhost = *trackerIgnoreLocalhost
	cfg.CapacityRequest = *capacityRequest
	cfg.ReuseportActivator = *reuseportActivator
	cfg.CheckpointRestoreTimeout = v1.Duration(*crTimeout)
	cfg.ForwardConnectTimeout = v1.Duration(*forwardConnectTimeout)
	if err := cfg.Write(opt); err != nil {
		return fmt.Errorf("writing config: %w", err)
	}

	if runtime == runtimeK3S {
		// for some reason, k3s containerd only has access to the busybox tar by
		// default. This breaks criu checkpoint since it needs the full gnu tar.
		// To work around this, we symlink tar in our opt path to /bin/tar.
		if err := linkTar(*hostOptPath); err != nil {
			return fmt.Errorf("unable to link tar: %w", err)
		}
	}

	restartRequired, err := configureContainerd(ctx, runtime)
	if err != nil {
		if restoreErr := restoreContainerdConfig(runtime, defaultContainerdConfigPath); restoreErr != nil {
			return fmt.Errorf("unable to configure and restore containerd config: %w: %w", restoreErr, err)
		}
		return fmt.Errorf("unable to configure containerd: %w", err)
	}

	if !restartRequired {
		return nil
	}

	switch runtime {
	case runtimeContainerd:
		return restartUnit(ctx, conn, "containerd.service")
	case runtimeRKE2:
		// for rke2/k3s we try restarting both services agent/server since we
		// don't know what our node is using. We return the error only if both
		// restarts fail.
		agentErr := restartUnit(ctx, conn, "rke2-agent.service")
		serverErr := restartUnit(ctx, conn, "rke2-server.service")

		if agentErr != nil && serverErr != nil {
			return fmt.Errorf("unable to restart rke2 agent/server: %w, %w", agentErr, serverErr)
		}

		return nil
	case runtimeK3S:
		agentErr := restartUnit(ctx, conn, "k3s-agent.service")
		serverErr := restartUnit(ctx, conn, "k3s.service")

		if agentErr != nil && serverErr != nil {
			return fmt.Errorf("unable to restart k3s agent/server: %w, %w", agentErr, serverErr)
		}

		return nil
	}

	return nil
}

func restartUnit(ctx context.Context, conn *dbus.Conn, service string) error {
	ch := make(chan string)
	if _, err := conn.TryRestartUnitContext(ctx, service, "replace", ch); err != nil {
		return fmt.Errorf("unable to restart %s", service)
	}
	<-ch

	return nil
}

func configureContainerd(ctx context.Context, runtime containerRuntime) (restartRequired bool, err error) {
	client, err := containerd.New(containerdSock, containerd.WithDefaultNamespace("k8s"))
	if err != nil {
		return false, fmt.Errorf("creating containerd client: %w", err)
	}

	v, err := client.Version(ctx)
	if err != nil {
		return false, fmt.Errorf("getting containerd version: %w", err)
	}
	log.Printf("configuring containerd %s", v.Version)
	if strings.HasPrefix(v.Version, "1") || strings.HasPrefix(v.Version, "v1") {
		return configureContainerdv1(ctx, runtime, defaultContainerdConfigPath)
	}
	return configureContainerdv2(ctx, runtime, defaultContainerdConfigPath)
}

func configureContainerdv2(ctx context.Context, runtime containerRuntime, containerdConfig string) (bool, error) {
	if err := migrateToImports(runtime, containerdConfig); err != nil {
		return false, fmt.Errorf("migrating to imports: %w", err)
	}

	conf := &config.Config{}
	if err := config.LoadConfig(ctx, containerdConfig, conf); err != nil {
		return false, fmt.Errorf("loading containerd config: %w", err)
	}

	if zeropodImportConfigured(conf.Imports) {
		log.Println("runtime already configured, no need to restart containerd")
		return false, nil
	}

	existingOpt, containerdOptPath, err := optConfigured(ctx, containerdConfig)
	if err != nil {
		return false, fmt.Errorf("could not check opt configuration: %w", err)
	}

	if err := backupContainerdConfig(containerdConfig); err != nil {
		return false, fmt.Errorf("backing up containerd config: %w", err)
	}

	if runtime == runtimeRKE2 || runtime == runtimeK3S {
		// for rke2/k3s the containerd config has to be customized via the
		// config.toml.tmpl file. So we make a copy of the original config and
		// insert our shim config into the template.
		if err := copyConfig(containerdConfig, containerdConfig+templateSuffix); err != nil {
			return false, fmt.Errorf("unable to copy config template: %w", err)
		}
		containerdConfig = containerdConfig + templateSuffix
	}

	if err := addZeropodConfigImport(containerdConfig, conf); err != nil {
		return false, err
	}

	optPath := *hostOptPath
	if existingOpt {
		optPath = containerdOptPath
	}

	if err := writeZeropodRuntimeConfig(containerdConfig, optPath, existingOpt, conf.Version, defaultRuntimeSystemdCgroup(conf)); err != nil {
		return false, err
	}

	// sanity check config by loading it again
	if err := config.LoadConfig(ctx, containerdConfig, &config.Config{}); err != nil {
		return false, fmt.Errorf("loading modified containerd config: %w", err)
	}

	return true, nil
}

func configureContainerdv1(ctx context.Context, runtime containerRuntime, containerdConfig string) (bool, error) {
	confContents, err := os.ReadFile(containerdConfig)
	if err != nil {
		return false, err
	}
	if strings.Contains(string(confContents), zeropodRuntimeKey) {
		log.Println("runtime already configured, no need to restart containerd")
		return false, nil
	}

	// backup the original config
	if err := copyConfig(containerdConfig, containerdConfig+configBackupSuffix); err != nil {
		return false, err
	}

	if runtime == runtimeRKE2 || runtime == runtimeK3S {
		// for rke2/k3s the containerd config has to be customized via the
		// config.toml.tmpl file. So we make a copy of the original config and
		// insert our shim config into the template.
		if err := copyConfig(containerdConfig, containerdConfig+templateSuffix); err != nil {
			return false, fmt.Errorf("unable to copy config template: %w", err)
		}
		containerdConfig = containerdConfig + templateSuffix
	}

	cfg, err := os.OpenFile(containerdConfig, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return false, err
	}
	//nolint:errcheck
	defer cfg.Close()

	configured, containerdOptPath, err := optConfigured(ctx, containerdConfig)
	if err != nil {
		return false, err
	}

	optPath := *hostOptPath
	if configured {
		optPath = containerdOptPath
	}

	conf := &config.Config{}
	if err := config.LoadConfig(ctx, containerdConfig, conf); err != nil {
		return false, fmt.Errorf("loading containerd config: %w", err)
	}

	annotations, err := annotationsToml()
	if err != nil {
		return false, err
	}
	if _, err := fmt.Fprintf(
		cfg, runtimeConfig,
		strings.TrimSuffix(optPath, "/"),
		annotations,
		defaultRuntimeSystemdCgroup(conf),
	); err != nil {
		return false, err
	}

	if !configured {
		if _, err := fmt.Fprintf(cfg, optPlugin, *hostOptPath); err != nil {
			return false, err
		}
	}

	return true, nil
}

func addZeropodConfigImport(containerdConfigPath string, conf *config.Config) error {
	importsConf := struct {
		Imports []string `toml:"imports"`
	}{}
	importsConf.Imports = conf.Imports
	importsConf.Imports = append(importsConf.Imports, zeropodTomlName)
	imports, err := toml.Marshal(importsConf)
	if err != nil {
		return err
	}

	cfgData, err := os.ReadFile(containerdConfigPath)
	if err != nil {
		return fmt.Errorf("opening containerd config: %w", err)
	}
	lines := strings.Split(string(cfgData), "\n")

	start, end, found := findImportsLines(lines)
	if found {
		if start == end {
			end++
		}
		lines = slices.Delete(lines, start, end)
	}

	vLine, ok := versionLine(lines)
	if !ok {
		return fmt.Errorf("version not found in containerd config")
	}
	lines = slices.Insert(lines, vLine+1, strings.TrimSpace(string(imports)))

	if err := os.WriteFile(containerdConfigPath, []byte(strings.Join(lines, "\n")), 0644); err != nil {
		return fmt.Errorf("writing containerd config: %w", err)
	}
	return nil
}

func versionLine(lines []string) (pos int, found bool) {
	for i, line := range lines {
		if strings.Contains(strings.TrimSpace(line), "version") {
			return i, true
		}
	}
	return 0, false
}

func findImportsLines(lines []string) (start int, end int, found bool) {
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "imports") {
			// handle multiline array
			if !strings.HasSuffix(strings.TrimSpace(line), "]") {
				for j, line := range lines[i:] {
					if strings.HasSuffix(strings.TrimSpace(line), "]") {
						return i, i + j + 1, true
					}
				}
			}
			return i, i, true
		}
	}
	return 0, 0, false
}

func zeropodImportConfigured(imports []string) bool {
	for _, imp := range imports {
		if filepath.Base(imp) == zeropodTomlName {
			return true
		}
	}
	return false
}

func zeropodRuntimeConfigPath(containerdConfig string) string {
	return filepath.Join(filepath.Dir(containerdConfig), zeropodTomlName)
}

func backupContainerdConfig(containerdConfig string) error {
	return copyConfig(containerdConfig, containerdConfig+configBackupSuffix)
}

func writeZeropodRuntimeConfig(containerdConfig, optPath string, existingOpt bool, version int, systemdCgroup bool) error {
	zeropodRuntimeConfig := fmt.Sprintf("%s\n%s", configVersion2, runtimeConfig)
	if version == 3 {
		zeropodRuntimeConfig = runtimeConfigV3
	}

	annotations, err := annotationsToml()
	if err != nil {
		return err
	}
	zeropodRuntimeConfig = fmt.Sprintf(
		zeropodRuntimeConfig,
		strings.TrimSuffix(optPath, "/"),
		annotations,
		systemdCgroup,
	)
	if !existingOpt {
		zeropodRuntimeConfig = zeropodRuntimeConfig + fmt.Sprintf(optPlugin, optPath)
	}
	if err := os.WriteFile(zeropodRuntimeConfigPath(containerdConfig), []byte(zeropodRuntimeConfig), 0644); err != nil {
		return fmt.Errorf("writing zeropod runtime config: %w", err)
	}
	return nil
}

// defaultRuntimeSystemdCgroup returns the SystemdCgroup option of the default
// CRI runtime, as the zeropod runtime has to use the same cgroup driver as
// the kubelet. Some distributions, such as DigitalOcean Kubernetes, use
// cgroupfs. It defaults to true if the option is not set.
func defaultRuntimeSystemdCgroup(conf *config.Config) bool {
	for _, plugin := range []string{"io.containerd.cri.v1.runtime", "io.containerd.grpc.v1.cri"} {
		cri, ok := conf.Plugins[plugin].(map[string]any)
		if !ok {
			continue
		}
		containerd, ok := cri["containerd"].(map[string]any)
		if !ok {
			continue
		}
		name, ok := containerd["default_runtime_name"].(string)
		if !ok || name == "" {
			name = "runc"
		}
		runtimes, ok := containerd["runtimes"].(map[string]any)
		if !ok {
			continue
		}
		runtime, ok := runtimes[name].(map[string]any)
		if !ok {
			continue
		}
		options, ok := runtime["options"].(map[string]any)
		if !ok {
			continue
		}
		if systemdCgroup, ok := options["SystemdCgroup"].(bool); ok {
			return systemdCgroup
		}
	}
	return true
}

func annotationsToml() (string, error) {
	var buf bytes.Buffer
	enc := toml.NewEncoder(&buf)
	enc.SetIndentSymbol("    ")
	if err := enc.Encode(struct {
		PodAnnotations []string `toml:"pod_annotations,multiline"`
	}{v1.ContainerdAnnotations}); err != nil {
		return "", fmt.Errorf("encoding pod annotations: %w", err)
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func restoreContainerdConfig(runtime containerRuntime, containerdConfigPath string) error {
	if _, err := os.Stat(containerdConfigPath + configBackupSuffix); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			log.Println("could not find config backup, either it has already been restored or it never existed")
			return nil
		}
	}

	if err := copyConfig(containerdConfigPath+configBackupSuffix, containerdConfigFile(runtime, containerdConfigPath)); err != nil {
		return err
	}

	if err := os.Remove(containerdConfigPath + configBackupSuffix); err != nil {
		return err
	}

	return nil
}

func migrateToImports(runtime containerRuntime, containerdConfigPath string) error {
	cfg, err := os.ReadFile(containerdConfigFile(runtime, containerdConfigPath))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("unable to read containerd config: %w", err)
	}
	if strings.Contains(string(cfg), "containerd.runtimes.zeropod") {
		if err := restoreContainerdConfig(runtime, containerdConfigPath); err != nil {
			return fmt.Errorf("unable to restore original config: %w", err)
		}
	}
	return nil
}

func containerdConfigFile(runtime containerRuntime, containerdConfigPath string) string {
	if strings.HasSuffix(containerdConfigPath, templateSuffix) {
		return containerdConfigPath
	}

	if runtime == runtimeRKE2 || runtime == runtimeK3S {
		containerdConfigPath = containerdConfigPath + templateSuffix
	}

	return containerdConfigPath
}

func copyConfig(from, to string) error {
	info, err := os.Stat(from)
	if err != nil {
		return fmt.Errorf("could not stat containerd config: %w", err)
	}
	originalConfig, err := os.ReadFile(from)
	if err != nil {
		return fmt.Errorf("could not read containerd config: %w", err)
	}
	if err := os.WriteFile(to, originalConfig, info.Mode()); err != nil {
		return fmt.Errorf("could not write config backup: %w", err)
	}

	return nil
}

func optConfigured(ctx context.Context, containerdConfig string) (bool, string, error) {
	conf := &config.Config{}
	if err := config.LoadConfig(ctx, containerdConfig, conf); err != nil {
		return false, "", err
	}
	if _, ok := conf.Plugins[containerdOptKey]; ok {
		optConfig := struct {
			Path string `toml:"path"`
		}{}

		if _, err := conf.Decode(ctx, containerdOptKey, &optConfig); err != nil {
			return false, "", err
		}

		if optConfig.Path != "" {
			return true, optConfig.Path, nil
		}
	}

	return false, "", nil
}

func optPath(ctx context.Context, runtime containerRuntime) string {
	ok, path, err := optConfigured(ctx, containerdConfigFile(runtime, defaultContainerdConfigPath))
	if err != nil {
		return defaultOptPath
	}
	if ok {
		return filepath.Join(hostRoot, path)
	}
	return defaultOptPath
}

func inClusterClient() (kubernetes.Interface, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}

	return kubernetes.NewForConfig(config)
}

// runUninstall removes all components installed by zeropod and restores the
// original configuration.
func runUninstall(ctx context.Context, client kubernetes.Interface, runtime containerRuntime) error {
	if err := os.RemoveAll(optPath(ctx, runtime)); err != nil {
		return fmt.Errorf("removing opt path: %w", err)
	}

	if err := restoreContainerdConfig(runtime, defaultContainerdConfigPath); err != nil {
		return err
	}

	return nil
}

func loadTLSCA(ctx context.Context, client kubernetes.Interface) error {
	// TODO: do not hardcode
	namespace := "zeropod-system"
	now := time.Now()
	secret, err := ensureTLSCA(ctx, client, namespace, now)
	if err != nil {
		return err
	}
	bundle, err := trustBundle(secret.Data, now)
	if err != nil {
		return err
	}
	if err := os.WriteFile("/tls/ca.crt", secret.Data[corev1.TLSCertKey], 0600); err != nil {
		return err
	}
	if err := os.WriteFile("/tls/ca.key", secret.Data[corev1.TLSPrivateKeyKey], 0600); err != nil {
		return err
	}
	if err := os.WriteFile("/tls/ca-bundle.crt", bundle, 0600); err != nil {
		return err
	}

	return nil
}

// ensureTLSCA returns the CA secret, creating or rotating it if needed. Updates
// are based on the resourceVersion of the secret, so when multiple nodes race,
// only the first one wins and the others re-evaluate based on its result.
func ensureTLSCA(ctx context.Context, client kubernetes.Interface, namespace string, now time.Time) (*corev1.Secret, error) {
	var secret *corev1.Secret
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var err error
		secret, err = client.CoreV1().Secrets(namespace).Get(ctx, caSecretName, metav1.GetOptions{})
		if kerrors.IsNotFound(err) {
			secret, err = generateTLSCA(ctx, client, namespace)
		}
		if err != nil {
			return err
		}
		data, reason, err := rotateTLSCA(secret.Data, now)
		if err != nil || data == nil {
			return err
		}
		updated := secret.DeepCopy()
		updated.Data = data
		updated, err = client.CoreV1().Secrets(namespace).Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		log.Printf("%s in secret %s/%s", reason, namespace, caSecretName)
		secret = updated
		return nil
	})
	return secret, err
}

// rotateTLSCA returns the new data of the CA secret and the reason for the
// change, or nil if no change is needed. Before the signing CA expires, a
// next CA is added to the trust bundle and later promoted to the signing CA,
// so pods get a chance to trust it before it is used.
func rotateTLSCA(data map[string][]byte, now time.Time) (map[string][]byte, string, error) {
	current, err := tls.X509KeyPair(data[corev1.TLSCertKey], data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return nil, "", fmt.Errorf("parsing CA secret: %w", err)
	}
	if key, ok := current.PrivateKey.(*mldsa.PrivateKey); !ok || key.PublicKey().Parameters() != node.KeyParameters() {
		newData, err := newTLSCAData()
		return newData, fmt.Sprintf("replaced CA with a new %s CA", node.KeyParameters()), err
	}

	remaining := current.Leaf.NotAfter.Sub(now)
	_, hasNext := data[caNextCertKey]
	switch {
	case hasNext && remaining < caPromoteBefore:
		bundle, err := trustBundle(data, now)
		if err != nil {
			return nil, "", err
		}
		return map[string][]byte{
			corev1.TLSCertKey:       data[caNextCertKey],
			corev1.TLSPrivateKeyKey: data[caNextKeyKey],
			caBundleKey:             bundle,
		}, "promoted next CA to signing CA", nil
	case remaining <= 0:
		newData, err := newTLSCAData()
		return newData, "replaced expired CA", err
	case !hasNext && remaining < caNextBefore:
		cert, key, err := newCA()
		if err != nil {
			return nil, "", err
		}
		newData := maps.Clone(data)
		newData[caNextCertKey] = cert
		newData[caNextKeyKey] = key
		newData[caBundleKey], err = trustBundle(newData, now)
		if err != nil {
			return nil, "", err
		}
		return newData, "added next CA to trust bundle", nil
	}
	return nil, "", nil
}

// trustBundle returns all CA certificates of the secret data that are not
// expired yet.
func trustBundle(data map[string][]byte, now time.Time) ([]byte, error) {
	var bundle []byte
	seen := map[string]bool{}
	for _, key := range []string{corev1.TLSCertKey, caNextCertKey, caBundleKey} {
		rest := data[key]
		for {
			var block *pem.Block
			block, rest = pem.Decode(rest)
			if block == nil {
				break
			}
			if block.Type != "CERTIFICATE" || seen[string(block.Bytes)] {
				continue
			}
			cert, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("parsing CA certificate in %s: %w", key, err)
			}
			if cert.NotAfter.Before(now) {
				continue
			}
			seen[string(block.Bytes)] = true
			bundle = append(bundle, pem.EncodeToMemory(block)...)
		}
	}
	return bundle, nil
}

func generateTLSCA(ctx context.Context, client kubernetes.Interface, namespace string) (*corev1.Secret, error) {
	data, err := newTLSCAData()
	if err != nil {
		return nil, err
	}
	secret := &corev1.Secret{
		Name:      caSecretName,
		Namespace: namespace,
		Data:      data,
		Type:      corev1.SecretTypeTLS,
	}
	secret, err = client.CoreV1().Secrets(namespace).Create(ctx, secret, metav1.CreateOptions{})
	if kerrors.IsAlreadyExists(err) {
		return client.CoreV1().Secrets(namespace).Get(ctx, caSecretName, metav1.GetOptions{})
	}

	return secret, err
}

func newTLSCAData() (map[string][]byte, error) {
	cert, key, err := newCA()
	if err != nil {
		return nil, err
	}
	return map[string][]byte{
		corev1.TLSCertKey:       cert,
		corev1.TLSPrivateKeyKey: key,
		caBundleKey:             cert,
	}, nil
}

func newCA() ([]byte, []byte, error) {
	ca, err := node.GenCert(nil, nil)
	if err != nil {
		return nil, nil, err
	}
	privBytes, err := x509.MarshalPKCS8PrivateKey(ca.PrivateKey)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to marshal private key: %w", err)
	}
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Certificate[0]})
	key := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privBytes})
	return cert, key, nil
}

func linkTar(opt string) error {
	if err := os.Symlink("/bin/tar", filepath.Join(opt, "bin", "tar")); !os.IsExist(err) {
		return err
	}
	return nil
}
