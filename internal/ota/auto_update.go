package ota

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	"gopkg.in/yaml.v3"
)

type UpgradeOutcome int

const (
	UpgradeFailed UpgradeOutcome = iota
	UpgradeSucceeded
	UpgradeDeferred
	UpgradeRolledBack
)

const autoUpdateField = "auto"

func isAutoUpdate(data map[string]any) bool {
	auto, _ := data[autoUpdateField].(bool)
	return auto
}

// SetAutoUpdateGate sets the check that must pass before an automatic update touches a container.
func (a *ActionHandlers) SetAutoUpdateGate(gate func() bool) {
	a.autoUpdateGate = gate
}

func (a *ActionHandlers) autoUpdateAllowed() bool {
	return a.autoUpdateGate != nil && a.autoUpdateGate()
}

func (a *ActionHandlers) applyAutoUpdate(serviceName string, yamlContent map[string]any, yamlPath, tag string, env map[string]string) UpgradeOutcome {
	if !a.autoUpdateAllowed() {
		return a.deferUpdate()
	}

	previous, err := a.captureDeployment(serviceName, tag)
	if err != nil {
		msg := fmt.Sprintf("Cannot update %s automatically: %v", serviceName, err)
		zap.S().Errorw(msg)
		a.progress.SendProgressUpdate("error", msg, 0)
		return UpgradeFailed
	}

	if err := a.files.UpdateEnvFile(serviceName, tag, env); err != nil {
		a.progress.SendProgressUpdate("error", err.Error(), 0)
		return UpgradeFailed
	}

	if !a.pullUpdate(yamlContent, tag) {
		a.restoreEnv(previous)
		return UpgradeFailed
	}

	if !a.autoUpdateAllowed() {
		a.restoreEnv(previous)
		return a.deferUpdate()
	}

	image := serviceImage(yamlContent, serviceName)
	if image == previous.image && a.docker.ImageID(image) == previous.imageID {
		a.restoreEnv(previous)
		a.progress.SendProgressUpdate("completed", serviceName+" already runs the published image", 100)
		return UpgradeSucceeded
	}

	err = a.swapServices(serviceName, yamlContent, yamlPath, tag)
	if err == nil {
		err = a.waitUntilStable(yamlContent)
	}
	if err != nil {
		return a.rollback(previous, tag, err)
	}

	a.docker.UntagImage(previous.rollbackRef)
	a.finishUpdate(tag)
	return UpgradeSucceeded
}

func serviceImage(compose map[string]any, serviceName string) string {
	cfg, _ := servicesMap(compose)[serviceName].(map[string]any)
	image, _ := cfg["image"].(string)
	return image
}

func (a *ActionHandlers) deferUpdate() UpgradeOutcome {
	zap.S().Infow("Automatic update postponed, robot is not charging")
	a.progress.SendProgressUpdate("cancelled", "Postponed until the robot is charging again", 0)
	return UpgradeDeferred
}

type deployment struct {
	serviceName string
	compose     map[string]any
	yamlPath    string
	image       string
	imageID     string
	rollbackRef string
	tag         string
	envPath     string
	env         []byte
	envExists   bool
}

func (a *ActionHandlers) captureDeployment(serviceName, newTag string) (*deployment, error) {
	compose, yamlPath, err := a.files.LoadLatestConfig(serviceName)
	if err != nil {
		return nil, err
	}

	services := servicesMap(compose)
	cfg, ok := services[serviceName].(map[string]any)
	if !ok || len(services) != 1 {
		return nil, errors.New("stored configuration does not describe exactly this service")
	}

	info, err := a.docker.Inspect(containerName(serviceName, cfg))
	if err != nil {
		return nil, err
	}
	if !info.Running {
		return nil, errors.New("container is not running")
	}

	image := serviceImage(compose, serviceName)
	if image != info.Image {
		return nil, fmt.Errorf("running image %s does not match the stored configuration %s", info.Image, image)
	}

	raw, err := os.ReadFile(yamlPath)
	if err != nil {
		return nil, err
	}
	saved := filepath.Join(a.files.updatesDir, serviceName+"_previous.yaml")
	if err := WriteFileAtomic(saved, raw); err != nil {
		return nil, err
	}

	d := &deployment{
		serviceName: serviceName,
		compose:     compose,
		yamlPath:    saved,
		image:       image,
		imageID:     info.ImageID,
		rollbackRef: "ota-rollback/" + serviceName + ":previous",
		tag:         extractTagFromYAML(compose),
		envPath:     filepath.Join(a.files.updatesDir, fmt.Sprintf("%s_%s.env", serviceName, newTag)),
	}

	d.env, err = os.ReadFile(d.envPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	d.envExists = err == nil

	if err := a.docker.TagImage(d.imageID, d.rollbackRef); err != nil {
		return nil, err
	}
	return d, nil
}

func (a *ActionHandlers) restoreEnv(previous *deployment) {
	var err error
	if previous.envExists {
		err = WriteFileAtomic(previous.envPath, previous.env)
	} else if err = os.Remove(previous.envPath); os.IsNotExist(err) {
		err = nil
	}
	if err != nil {
		zap.S().Warnw("Failed to restore env file", "path", previous.envPath, "error", err)
	}
}

func (a *ActionHandlers) rollback(previous *deployment, tag string, cause error) UpgradeOutcome {
	zap.S().Errorw("Automatic update failed, rolling back", "service", previous.serviceName, "tag", tag, "error", cause)
	a.progress.SendProgressUpdate("rolling_back", "Update failed, restoring the previous version", 90)

	a.restoreEnv(previous)
	err := a.docker.TagImage(previous.rollbackRef, previous.image)
	if err == nil {
		err = a.swapServices(previous.serviceName, previous.compose, previous.yamlPath, previous.tag)
	}
	if err != nil {
		msg := fmt.Sprintf("Update to %s failed: %v. Restoring the previous version also failed: %v", tag, cause, err)
		zap.S().Errorw(msg)
		a.progress.SendProgressUpdate("error", msg, 90)
		return UpgradeRolledBack
	}

	msg := fmt.Sprintf("Update to %s failed and the previous version was restored: %v", tag, cause)
	zap.S().Warnw(msg)
	a.progress.SendProgressUpdate("error", msg, 100)
	return UpgradeRolledBack
}

func (a *ActionHandlers) waitUntilStable(compose map[string]any) error {
	a.progress.SendProgressUpdate("verifying", "Checking that the new version stays up", 85)

	deadline := time.Now().Add(a.healthWindow)
	for {
		for serviceName, cfg := range servicesMap(compose) {
			cn := containerName(serviceName, cfg)
			info, err := a.docker.Inspect(cn)
			if err != nil {
				return err
			}
			if !info.Running || info.RestartCount > 0 {
				return fmt.Errorf("%s did not stay up", cn)
			}
			if info.Health == "unhealthy" {
				return fmt.Errorf("%s is unhealthy", cn)
			}
		}

		if !time.Now().Before(deadline) {
			return nil
		}
		time.Sleep(a.healthInterval)
	}
}

// HasStoredConfig reports whether a service was installed through OTA with the given image.
func (m *FileManager) HasStoredConfig(serviceName, image string) bool {
	data, err := os.ReadFile(filepath.Join(m.updatesDir, serviceName+"_latest.yaml"))
	if err != nil {
		return false
	}
	var compose map[string]any
	if err := yaml.Unmarshal(data, &compose); err != nil {
		return false
	}
	return image != "" && serviceImage(compose, serviceName) == image
}

type ContainerInfo struct {
	Image        string
	ImageID      string
	Digests      []string
	Running      bool
	RestartCount int
	Health       string
}

// Inspect returns the state of a container and the digests of the image it runs.
func (d *DockerManager) Inspect(name string) (ContainerInfo, error) {
	var containers []struct {
		Image        string
		RestartCount int
		Config       struct{ Image string }
		State        struct {
			Status string
			Health *struct{ Status string }
		}
	}
	if err := inspectJSON(&containers, "container", name); err != nil {
		return ContainerInfo{}, err
	}
	if len(containers) == 0 {
		return ContainerInfo{}, fmt.Errorf("container %s not found", name)
	}

	c := containers[0]
	info := ContainerInfo{
		Image:        c.Config.Image,
		ImageID:      c.Image,
		Running:      c.State.Status == "running",
		RestartCount: c.RestartCount,
	}
	if c.State.Health != nil {
		info.Health = c.State.Health.Status
	}

	var images []struct{ RepoDigests []string }
	if err := inspectJSON(&images, "image", c.Image); err != nil {
		zap.S().Warnw("Failed to inspect image", "container", name, "error", err)
		return info, nil
	}
	for _, image := range images {
		for _, repoDigest := range image.RepoDigests {
			if _, digest, ok := strings.Cut(repoDigest, "@sha256:"); ok {
				info.Digests = append(info.Digests, digest)
			}
		}
	}
	return info, nil
}

func inspectJSON(out any, kind, name string) error {
	res, err := runCommand(10*time.Second, "", "docker", kind, "inspect", name)
	if err != nil {
		return err
	}
	if res.timedOut {
		return fmt.Errorf("timeout inspecting %s %s", kind, name)
	}
	if res.code != 0 {
		return fmt.Errorf("inspect %s %s: %s", kind, name, strings.TrimSpace(res.stderr))
	}
	return json.Unmarshal([]byte(res.stdout), out)
}

// ImageID returns the ID of a local image, or "" when it is not on disk.
func (d *DockerManager) ImageID(ref string) string {
	var images []struct{ Id string }
	if err := inspectJSON(&images, "image", ref); err != nil || len(images) == 0 {
		return ""
	}
	return images[0].Id
}

// TagImage points ref at an image that is already on disk.
func (d *DockerManager) TagImage(imageID, ref string) error {
	res, err := runCommand(10*time.Second, "", "docker", "tag", imageID, ref)
	if err != nil {
		return err
	}
	if res.timedOut || res.code != 0 {
		return fmt.Errorf("docker tag %s failed: %s", ref, strings.TrimSpace(res.stderr))
	}
	return nil
}

// UntagImage removes ref, leaving the image to the next cleanup if nothing else uses it.
func (d *DockerManager) UntagImage(ref string) {
	res, err := runCommand(30*time.Second, "", "docker", "rmi", "--no-prune", ref)
	if err != nil || res.timedOut || res.code != 0 {
		zap.S().Warnw("Failed to remove image tag", "ref", ref, "error", err, "stderr", res.stderr)
	}
}
