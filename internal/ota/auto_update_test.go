package ota

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Stands in for docker and docker-compose: each file in $FAKE_DOCKER is part of the state.
const fakeDocker = `#!/bin/sh
cd "$FAKE_DOCKER"
[ "${0##*/}" = docker-compose ] && set -- compose "$@"
image() { cat "ref_$(echo "$1" | tr '/:' '__')" 2>/dev/null; }
case "$1 $2" in
"container inspect")
	[ -f running ] || exit 1
	id=$(cat running)
	status=running; restarts=0
	[ "$id" = "$(cat broken 2>/dev/null)" ] && restarts=2
	echo '[{"Image":"'$id'","RestartCount":'$restarts',"Config":{"Image":"'$(cat config_image)'"},"State":{"Status":"'$status'"}}]' ;;
"image inspect")
	case "$3" in sha*) id=$3 ;; *) id=$(image "$3") ;; esac
	[ -n "$id" ] || exit 1
	echo '[{"Id":"'$id'","RepoDigests":[]}]' ;;
"compose -f")
	ref=$(sed -n 's/.*image: //p' "$3")
	echo "$4 $ref" >> calls
	case "$4" in
	pull)
		[ -f pull_fails ] && exit 1
		[ -f unplug_on_pull ] && rm -f charging
		cat published > "ref_$(echo "$ref" | tr '/:' '__')" ;;
	up)
		image "$ref" > running
		echo "$ref" > config_image ;;
	esac ;;
"ps -q") [ -f running ] && echo id ;;
"stop app") echo stop >> calls ;;
"rm app") rm -f running ;;
"tag "*)
	case "$2" in sha*) id=$2 ;; *) id=$(image "$2") ;; esac
	[ -n "$id" ] || exit 1
	echo "$id" > "ref_$(echo "$3" | tr '/:' '__')" ;;
"rmi "*) rm -f "ref_$(echo "$3" | tr '/:' '__')" ;;
esac
exit 0
`

type autoUpdateRig struct {
	t       *testing.T
	state   string
	updates string
	ws      *fakeWS
	actions *ActionHandlers
}

func newAutoUpdateRig(t *testing.T) *autoUpdateRig {
	t.Helper()
	r := &autoUpdateRig{t: t, state: t.TempDir(), updates: t.TempDir(), ws: &fakeWS{}}

	bin := t.TempDir()
	for _, name := range []string{"docker", "docker-compose"} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(fakeDocker), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	t.Setenv("FAKE_DOCKER", r.state)

	r.set("running", "sha256:old")
	r.set("ref_app_latest", "sha256:old")
	r.set("config_image", "app:latest")
	r.set("published", "sha256:new")
	r.set("charging", "")

	files, err := NewFileManager(r.updates)
	if err != nil {
		t.Fatal(err)
	}
	progress := NewProgressReporter(r.ws)
	docker := NewDockerManager(progress)
	r.actions = NewActionHandlers(docker, progress, files, NewECRHandler(docker, progress, "", ""), nil)
	r.actions.healthWindow = 0
	r.actions.healthInterval = time.Millisecond
	r.actions.SetAutoUpdateGate(func() bool { return r.get("charging") != "missing" })

	r.write(r.updates, "app_latest.yaml", compose("app:latest", "old"))
	r.write(r.updates, "app_latest.env", "MODE=old\n")
	return r
}

func compose(image, label string) string {
	return "services:\n  app:\n    container_name: app\n    hostname: " + label + "\n    image: " + image + "\n"
}

func (r *autoUpdateRig) write(dir, name, content string) {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func (r *autoUpdateRig) set(name, content string) { r.write(r.state, name, content) }

func (r *autoUpdateRig) read(dir, name string) string {
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return "missing"
	}
	return strings.TrimSpace(string(raw))
}

func (r *autoUpdateRig) get(name string) string { return r.read(r.state, name) }

func (r *autoUpdateRig) update(tag string) UpgradeOutcome {
	r.t.Helper()
	image := "app:" + tag
	r.write(r.state, "new.yaml", compose(image, "new"))
	parsed := map[string]any{"services": map[string]any{
		"app": map[string]any{"container_name": "app", "image": image},
	}}
	return r.actions.applyAutoUpdate("app", parsed, filepath.Join(r.state, "new.yaml"), tag, map[string]string{"MODE": "new"})
}

func (r *autoUpdateRig) lastStatus() string {
	frames := r.ws.ofType("ota_progress")
	if len(frames) == 0 {
		return ""
	}
	return frames[len(frames)-1]["status"].(string)
}

func (r *autoUpdateRig) expect(what, got, want string) {
	r.t.Helper()
	if got != want {
		r.t.Fatalf("%s: got %q, want %q", what, got, want)
	}
}

func (r *autoUpdateRig) expectPreviousDeployment() {
	r.t.Helper()
	r.expect("running image", r.get("running"), "sha256:old")
	r.expect("env", r.read(r.updates, "app_latest.env"), "MODE=old")
	if !strings.Contains(r.read(r.updates, "app_latest.yaml"), "hostname: old") {
		r.t.Fatal("the stored configuration is not the previous one")
	}
}

func TestAutoUpdateDownloadsBeforeStopping(t *testing.T) {
	r := newAutoUpdateRig(t)

	if outcome := r.update("latest"); outcome != UpgradeSucceeded {
		t.Fatalf("outcome %v", outcome)
	}

	r.expect("calls", r.get("calls"), "pull app:latest\nstop\nup app:latest")
	r.expect("running image", r.get("running"), "sha256:new")
	r.expect("rollback image", r.get("ref_ota-rollback_app_previous"), "missing")
	r.expect("env", r.read(r.updates, "app_latest.env"), "MODE=new")
	r.expect("status", r.lastStatus(), "completed")
}

func TestAutoUpdateWaitsForTheCharger(t *testing.T) {
	r := newAutoUpdateRig(t)
	_ = os.Remove(filepath.Join(r.state, "charging"))

	if outcome := r.update("latest"); outcome != UpgradeDeferred {
		t.Fatalf("outcome %v", outcome)
	}

	r.expect("calls", r.get("calls"), "missing")
	r.expect("status", r.lastStatus(), "cancelled")
	r.expectPreviousDeployment()
}

func TestAutoUpdateStopsWhenTheRobotLeavesDuringTheDownload(t *testing.T) {
	r := newAutoUpdateRig(t)
	r.set("unplug_on_pull", "")

	if outcome := r.update("latest"); outcome != UpgradeDeferred {
		t.Fatalf("outcome %v", outcome)
	}
	r.expect("calls", r.get("calls"), "pull app:latest")
	r.expect("rollback image", r.get("ref_ota-rollback_app_previous"), "sha256:old")
	r.expectPreviousDeployment()

	_ = os.Remove(filepath.Join(r.state, "unplug_on_pull"))
	r.set("charging", "")
	if outcome := r.update("latest"); outcome != UpgradeSucceeded {
		t.Fatalf("outcome on the next charge %v", outcome)
	}
	r.expect("running image", r.get("running"), "sha256:new")
}

func TestAutoUpdateFailedDownloadLeavesTheContainerAlone(t *testing.T) {
	r := newAutoUpdateRig(t)
	r.set("pull_fails", "")

	if outcome := r.update("latest"); outcome != UpgradeFailed {
		t.Fatalf("outcome %v", outcome)
	}

	r.expect("calls", r.get("calls"), "pull app:latest")
	r.expectPreviousDeployment()
}

func TestAutoUpdateRollsBack(t *testing.T) {
	for _, tag := range []string{"latest", "v1.0.2"} {
		t.Run(tag, func(t *testing.T) {
			r := newAutoUpdateRig(t)
			r.set("broken", "sha256:new")

			if outcome := r.update(tag); outcome != UpgradeRolledBack {
				t.Fatalf("outcome %v", outcome)
			}

			r.expect("status", r.lastStatus(), "error")
			r.expect("container image", r.get("config_image"), "app:latest")
			r.expectPreviousDeployment()
		})
	}
}

func TestAutoUpdateSkipsTheRestartWhenTheImageIsTheSame(t *testing.T) {
	r := newAutoUpdateRig(t)
	r.set("published", "sha256:old")

	if outcome := r.update("latest"); outcome != UpgradeSucceeded {
		t.Fatalf("outcome %v", outcome)
	}

	r.expect("calls", r.get("calls"), "pull app:latest")
	r.expectPreviousDeployment()
}

func TestAutoUpdateNeedsAWayBack(t *testing.T) {
	r := newAutoUpdateRig(t)
	r.write(r.updates, "app_latest.yaml", compose("app:other", "old"))

	if outcome := r.update("latest"); outcome != UpgradeFailed {
		t.Fatalf("outcome %v", outcome)
	}
	r.expect("calls", r.get("calls"), "missing")
}

func TestManualUpdateIgnoresTheCharger(t *testing.T) {
	r := newAutoUpdateRig(t)
	_ = os.Remove(filepath.Join(r.state, "charging"))
	r.write(r.state, "new.yaml", compose("app:latest", "new"))
	parsed := map[string]any{"services": map[string]any{
		"app": map[string]any{"container_name": "app", "image": "app:latest"},
	}}

	if !r.actions.applyOTAUpdate("app", parsed, filepath.Join(r.state, "new.yaml"), "latest") {
		t.Fatal("manual update failed")
	}

	r.expect("calls", r.get("calls"), "pull app:latest\nstop\nup app:latest")
}
