package agent

import "testing"

func TestUpdateTarget(t *testing.T) {
	versions := map[string]publishedVersion{
		"latest":         {Tag: "latest", ImageSHA256: "new"},
		"v1.0.1":         {Tag: "v1.0.1", ImageSHA256: "s1"},
		"v1.0.2-beta.2":  {Tag: "v1.0.2-beta.2", ImageSHA256: "b2"},
		"v1.0.2-beta.10": {Tag: "v1.0.2-beta.10", ImageSHA256: "b10"},
	}
	withStable := map[string]publishedVersion{
		"v1.0.2":        {Tag: "v1.0.2"},
		"v1.0.2-beta.1": {Tag: "v1.0.2-beta.1"},
	}
	onlyLatest := map[string]publishedVersion{"latest": {Tag: "latest", ImageSHA256: "new"}}

	tests := []struct {
		name     string
		channel  string
		tag      string
		digests  []string
		versions map[string]publishedVersion
		want     string
	}{
		{"stable ignores betas", "stable", "v1.0.0", nil, versions, "v1.0.1"},
		{"stable is current", "stable", "v1.0.1", nil, versions, ""},
		{"stable does not downgrade a beta", "stable", "v1.0.2-beta.2", nil, versions, ""},
		{"stable replaces its own beta", "stable", "v1.0.2-beta.1", nil, withStable, "v1.0.2"},
		{"beta compares numerically", "beta", "v1.0.2-beta.2", []string{"b2"}, versions, "v1.0.2-beta.10"},
		{"beta moves on from stable", "beta", "v1.0.1", nil, versions, "v1.0.2-beta.10"},
		{"beta prefers a newer stable", "beta", "v1.0.2-beta.1", nil, withStable, "v1.0.2"},
		{"beta rebuilt", "beta", "v1.0.2-beta.10", []string{"old"}, versions, "v1.0.2-beta.10"},
		{"beta is current", "beta", "v1.0.2-beta.10", []string{"b10"}, versions, ""},
		{"latest has a new build", "latest", "latest", []string{"old"}, versions, "latest"},
		{"latest is current", "latest", "latest", []string{"other", "new"}, versions, ""},
		{"latest without a local digest", "latest", "latest", nil, versions, ""},
		{"release moves to latest", "latest", "v1.0.1", nil, versions, "latest"},
		{"latest stays off stable", "stable", "latest", []string{"old"}, versions, ""},
		{"latest stays off beta", "beta", "latest", []string{"old"}, versions, ""},
		{"no release published", "stable", "v1.0.0", nil, onlyLatest, ""},
		{"third-party tag", "latest", "26.09-py3", []string{"old"}, versions, ""},
		{"unknown channel", "nightly", "v1.0.0", nil, versions, ""},
		{"no channel", "", "v1.0.0", nil, versions, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target, ok := updateTarget(tt.channel, tt.tag, tt.digests, tt.versions)
			if !ok {
				target.Tag = ""
			}
			if target.Tag != tt.want {
				t.Fatalf("got %q, want %q", target.Tag, tt.want)
			}
		})
	}
}
