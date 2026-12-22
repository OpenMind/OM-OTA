package agent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/OpenMind/OM1-OTA/internal/ota"
)

const (
	autoUpdateInterval   = 5 * time.Minute
	autoUpdateRetryDelay = 6 * time.Hour
	orchestratorService  = "orchestrator"
)

var autoUpdateExcluded = []string{"ota_agent", "ota_updater"}

type AutoUpdateOptions struct {
	SettingsURL string
	VersionsURL string
	ChargingURL string
	StateFile   string
}

type autoUpdateSettings struct {
	Enabled bool   `json:"enabled"`
	Channel string `json:"channel"`
}

type chargingStatus struct {
	IsCharging  bool   `json:"is_charging"`
	UndockState string `json:"undock_state"`
}

type autoUpdater struct {
	agent      *Agent
	opts       AutoUpdateOptions
	mu         sync.Mutex
	attempted  map[string]string
	retryAfter map[string]time.Time
}

func newAutoUpdater(a *Agent, opts AutoUpdateOptions) *autoUpdater {
	u := &autoUpdater{
		agent:      a,
		opts:       opts,
		attempted:  map[string]string{},
		retryAfter: map[string]time.Time{},
	}
	u.load()
	a.base.Actions.SetAutoUpdateGate(u.allowed)
	a.base.SetUpgradeCallback(u.record)
	return u
}

func (u *autoUpdater) run() {
	ticker := time.NewTicker(autoUpdateInterval)
	defer ticker.Stop()
	for range ticker.C {
		u.check()
	}
}

func (u *autoUpdater) check() {
	if !u.agent.base.Queue.Idle() {
		return
	}

	settings, err := u.settings()
	if err != nil {
		zap.S().Warnw("Failed to fetch auto-update settings", "error", err)
		return
	}
	if !settings.Enabled || !u.isCharging() {
		return
	}

	var versions map[string]map[string]publishedVersion
	if err := u.getJSON(u.opts.VersionsURL, false, &versions); err != nil {
		zap.S().Warnw("Failed to fetch published versions", "error", err)
		return
	}

	for _, service := range u.services() {
		published := map[string]publishedVersion{}
		for key, services := range versions {
			if v, ok := services[service]; ok {
				published[key] = v
			}
		}
		if len(published) == 0 {
			continue
		}

		if u.updateService(service, settings.Channel, published) {
			return
		}
	}
}

func (u *autoUpdater) updateService(service, channel string, published map[string]publishedVersion) bool {
	info, err := u.agent.base.Docker.Inspect(service)
	if err != nil || !info.Running {
		return false
	}

	target, ok := updateTarget(channel, imageTag(info.Image), info.Digests, published)
	if !ok || !u.shouldAttempt(service, target.Tag, target.ImageSHA256) {
		return false
	}

	if !u.agent.base.Files.HasStoredConfig(service, info.Image) {
		zap.S().Infow("Skipping auto-update, container was not installed through OTA", "service", service)
		return false
	}

	message, err := json.Marshal(map[string]any{
		"action":        "upgrade",
		"service_name":  service,
		"tag":           target.Tag,
		"s3_url":        target.S3URL,
		"checksum":      target.Checksum,
		"image_sha256":  target.ImageSHA256,
		"env_variables": u.environment(service, info.Image, target.Tag),
		"auto":          true,
	})
	if err != nil {
		zap.S().Errorw("Failed to encode auto-update command", "service", service, "error", err)
		return false
	}

	zap.S().Infow("Queueing auto-update", "service", service, "from", info.Image, "to", target.Tag, "channel", channel)
	u.agent.base.Queue.Handle(message)
	return true
}

func (u *autoUpdater) services() []string {
	var services []string
	for name := range u.agent.snapshotDescriptions() {
		if name != orchestratorService && !slices.Contains(autoUpdateExcluded, name) {
			services = append(services, name)
		}
	}
	slices.Sort(services)
	return append(services, orchestratorService)
}

func (u *autoUpdater) environment(service, image, tag string) map[string]string {
	downloader := u.agent.base.Downloader()
	if err := downloader.DownloadSchema(tag); err != nil {
		zap.S().Warnw("Failed to download schema", "tag", tag, "error", err)
	}

	env := downloader.GetDefaultEnv(service, tag)
	for key, value := range u.agent.containerEnvVars(service, image) {
		env[key] = value
	}
	return env
}

func (u *autoUpdater) settings() (autoUpdateSettings, error) {
	var settings autoUpdateSettings
	err := u.getJSON(u.opts.SettingsURL, true, &settings)
	return settings, err
}

func (u *autoUpdater) allowed() bool {
	settings, err := u.settings()
	return err == nil && settings.Enabled && u.isCharging()
}

func (u *autoUpdater) isCharging() bool {
	var status chargingStatus
	if err := u.getJSON(u.opts.ChargingURL, false, &status); err != nil {
		zap.S().Infow("Charging status unavailable, not updating", "error", err)
		return false
	}
	return status.IsCharging && status.UndockState != "running"
}

func (u *autoUpdater) getJSON(url string, authenticate bool, out any) error {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if authenticate {
		req.Header.Set("x-api-key", u.agent.apiKey)
	}

	resp, err := u.agent.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func buildKey(tag, sha256 string) string {
	return strings.Join([]string{tag, sha256}, "@")
}

func (u *autoUpdater) shouldAttempt(service, tag, sha256 string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.attempted[service] != buildKey(tag, sha256) && time.Now().After(u.retryAfter[service])
}

func (u *autoUpdater) record(data map[string]any, outcome ota.UpgradeOutcome) {
	if auto, _ := data["auto"].(bool); !auto {
		return
	}
	service, _ := data["service_name"].(string)
	tag, _ := data["tag"].(string)
	sha256, _ := data["image_sha256"].(string)

	u.mu.Lock()
	defer u.mu.Unlock()

	switch outcome {
	case ota.UpgradeSucceeded, ota.UpgradeRolledBack:
		u.attempted[service] = buildKey(tag, sha256)
		u.persistLocked()
	case ota.UpgradeFailed:
		u.retryAfter[service] = time.Now().Add(autoUpdateRetryDelay)
	}
}

func (u *autoUpdater) load() {
	raw, err := os.ReadFile(u.opts.StateFile)
	if err != nil {
		if !os.IsNotExist(err) {
			zap.S().Warnw("Failed to read auto-update state", "path", u.opts.StateFile, "error", err)
		}
		return
	}

	attempted := map[string]string{}
	if err := json.Unmarshal(raw, &attempted); err != nil {
		zap.S().Warnw("Ignoring unreadable auto-update state", "path", u.opts.StateFile, "error", err)
		return
	}
	if attempted != nil {
		u.attempted = attempted
	}
}

func (u *autoUpdater) persistLocked() {
	payload, err := json.Marshal(u.attempted)
	if err == nil {
		err = ota.WriteFileAtomic(u.opts.StateFile, payload)
	}
	if err != nil {
		zap.S().Warnw("Failed to write auto-update state", "path", u.opts.StateFile, "error", err)
	}
}
