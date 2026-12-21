package agent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OpenMind/OM1-OTA/internal/ota"
)

type robot struct {
	settings string
	charging string
	versions string
	apiKey   string
	dir      string
}

const oldBuild = "registry/app:latest"

func newRobot(t *testing.T) (*robot, *autoUpdater) {
	t.Helper()
	r := &robot{
		settings: `{"enabled":true,"channel":"latest"}`,
		charging: `{"is_charging":true,"undock_state":"done"}`,
		versions: `{"latest":{
			"lumen":{"tag":"latest","s3_url":"https://x/lumen.yml","checksum":"c","image_sha256":"new"},
			"orchestrator":{"tag":"latest","s3_url":"https://x/orchestrator.yml","checksum":"c","image_sha256":"new"},
			"ota_agent":{"tag":"latest","s3_url":"https://x/ota_agent.yml","checksum":"c","image_sha256":"new"}}}`,
		dir: t.TempDir(),
	}

	mux := http.NewServeMux()
	reply := func(body *string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			if *body == "" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			fmt.Fprint(w, *body)
		}
	}
	mux.HandleFunc("/settings", func(w http.ResponseWriter, req *http.Request) {
		r.apiKey = req.Header.Get("x-api-key")
		reply(&r.settings)(w, req)
	})
	mux.HandleFunc("/charging", reply(&r.charging))
	mux.HandleFunc("/versions", func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("x-api-key") != "" {
			t.Error("API key sent to the versions host")
		}
		reply(&r.versions)(w, req)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	bin := t.TempDir()
	script := `#!/bin/sh
case "$1 $2 $3" in
"container inspect missing") exit 1 ;;
"container inspect "*) echo '[{"Image":"sha256:old","Config":{"Image":"` + oldBuild + `"},"State":{"Status":"running"}}]' ;;
"image inspect "*) echo '[{"Id":"sha256:old","RepoDigests":["registry/app@sha256:old"]}]' ;;
*) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

	for _, service := range []string{"lumen", "orchestrator", "ota_agent"} {
		r.store(t, service, oldBuild)
	}

	base, err := ota.New(ota.Options{ServerURL: "ws://localhost", APIKey: "key", APIKeyID: "id", UpdatesDir: r.dir})
	if err != nil {
		t.Fatal(err)
	}
	a := New(base, server.URL, "key", "", "")
	a.descriptions = map[string]string{"lumen": "", "orchestrator": "", "ota_agent": ""}
	a.EnableAutoUpdate(AutoUpdateOptions{
		SettingsURL: server.URL + "/settings",
		ChargingURL: server.URL + "/charging",
		VersionsURL: server.URL + "/versions",
		StateFile:   filepath.Join(r.dir, "auto_update.json"),
	})
	return r, a.autoUpdater
}

func (r *robot) store(t *testing.T, service, image string) {
	t.Helper()
	compose := fmt.Sprintf("services:\n  %s:\n    image: %s\n", service, image)
	if err := os.WriteFile(filepath.Join(r.dir, service+"_latest.yaml"), []byte(compose), 0o644); err != nil {
		t.Fatal(err)
	}
}

func queued(u *autoUpdater) []string {
	var services []string
	for _, item := range u.agent.base.Queue.Snapshot().Queued {
		services = append(services, item.ServiceName)
	}
	return services
}

func expectQueued(t *testing.T, u *autoUpdater, want ...string) {
	t.Helper()
	if got := queued(u); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("queued %v, want %v", got, want)
	}
}

func TestAutoUpdateQueuesOneServiceAtATime(t *testing.T) {
	r, u := newRobot(t)

	u.check()
	u.check()

	expectQueued(t, u, "lumen")
	if r.apiKey != "key" {
		t.Fatalf("settings requested with key %q", r.apiKey)
	}
}

func TestAutoUpdateLeavesTheOrchestratorForLast(t *testing.T) {
	_, u := newRobot(t)
	u.attempted["lumen"] = buildKey("latest", "new")

	u.check()

	expectQueued(t, u, "orchestrator")
}

func TestAutoUpdateNeverTouchesOTAContainers(t *testing.T) {
	_, u := newRobot(t)
	u.attempted["lumen"] = buildKey("latest", "new")
	u.attempted["orchestrator"] = buildKey("latest", "new")

	u.check()

	expectQueued(t, u)
}

func TestAutoUpdateStaysIdle(t *testing.T) {
	tests := map[string]func(*robot){
		"disabled":              func(r *robot) { r.settings = `{"enabled":false,"channel":"latest"}` },
		"settings unavailable":  func(r *robot) { r.settings = "" },
		"not charging":          func(r *robot) { r.charging = `{"is_charging":false}` },
		"undocking":             func(r *robot) { r.charging = `{"is_charging":true,"undock_state":"running"}` },
		"charging unavailable":  func(r *robot) { r.charging = "" },
		"versions unavailable":  func(r *robot) { r.versions = "" },
		"other channel":         func(r *robot) { r.settings = `{"enabled":true,"channel":"stable"}` },
		"not installed via OTA": func(r *robot) { _ = os.RemoveAll(r.dir) },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			r, u := newRobot(t)
			change(r)

			u.check()

			expectQueued(t, u)
		})
	}
}

func outcomeData(auto bool) map[string]any {
	return map[string]any{"service_name": "lumen", "tag": "latest", "image_sha256": "new", "auto": auto}
}

func TestAutoUpdateDoesNotRepeatABuild(t *testing.T) {
	for name, outcome := range map[string]ota.UpgradeOutcome{
		"succeeded":   ota.UpgradeSucceeded,
		"rolled back": ota.UpgradeRolledBack,
	} {
		t.Run(name, func(t *testing.T) {
			_, u := newRobot(t)
			u.record(outcomeData(true), outcome)

			restarted := newAutoUpdater(u.agent, u.opts)

			if restarted.shouldAttempt("lumen", "latest", "new") {
				t.Fatal("the same build would be installed again")
			}
			if !restarted.shouldAttempt("lumen", "latest", "newer") {
				t.Fatal("a newer build is blocked")
			}
		})
	}
}

func TestAutoUpdateRetries(t *testing.T) {
	_, u := newRobot(t)

	u.record(outcomeData(true), ota.UpgradeDeferred)
	if !u.shouldAttempt("lumen", "latest", "new") {
		t.Fatal("a postponed update must run on the next charge")
	}

	u.record(outcomeData(false), ota.UpgradeFailed)
	if !u.shouldAttempt("lumen", "latest", "new") {
		t.Fatal("a manual failure must not delay auto-update")
	}

	u.record(outcomeData(true), ota.UpgradeFailed)
	if u.shouldAttempt("lumen", "latest", "new") {
		t.Fatal("a failed update must wait before the next attempt")
	}

	u.retryAfter["lumen"] = time.Now().Add(-time.Second)
	if !u.shouldAttempt("lumen", "latest", "new") {
		t.Fatal("a failed update must be retried later")
	}
}

func TestAutoUpdateStateSurvivesCorruption(t *testing.T) {
	r, u := newRobot(t)
	for _, content := range []string{"{", "null"} {
		if err := os.WriteFile(filepath.Join(r.dir, "auto_update.json"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		restarted := newAutoUpdater(u.agent, u.opts)
		restarted.record(outcomeData(true), ota.UpgradeSucceeded)

		var saved map[string]string
		raw, _ := os.ReadFile(filepath.Join(r.dir, "auto_update.json"))
		if err := json.Unmarshal(raw, &saved); err != nil || saved["lumen"] != "latest@new" {
			t.Fatalf("saved %s (%v)", raw, err)
		}
	}
}
