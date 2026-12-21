package agent

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	channelLatest = "latest"
	channelBeta   = "beta"
	channelStable = "stable"
)

var reVersion = regexp.MustCompile(`^v?(\d+)\.(\d+)\.(\d+)(?:-beta((?:\.\d+)*))?$`)

type publishedVersion struct {
	Tag         string `json:"tag"`
	S3URL       string `json:"s3_url"`
	Checksum    string `json:"checksum"`
	ImageSHA256 string `json:"image_sha256"`
}

type version struct {
	core [3]int
	beta []int
}

func parseVersion(tag string) (version, bool) {
	m := reVersion.FindStringSubmatch(tag)
	if m == nil {
		return version{}, false
	}

	var v version
	for i := range v.core {
		v.core[i], _ = strconv.Atoi(m[i+1])
	}

	if strings.Contains(tag, "-") {
		v.beta = []int{}
		for _, part := range strings.Split(m[4], ".") {
			if n, err := strconv.Atoi(part); err == nil {
				v.beta = append(v.beta, n)
			}
		}
	}
	return v, true
}

func (v version) isBeta() bool {
	return v.beta != nil
}

func (v version) compare(other version) int {
	if order := slices.Compare(v.core[:], other.core[:]); order != 0 {
		return order
	}
	switch {
	case v.isBeta() && !other.isBeta():
		return -1
	case !v.isBeta() && other.isBeta():
		return 1
	}
	return slices.Compare(v.beta, other.beta)
}

// updateTarget returns the version a container should move to, if any.
func updateTarget(channel, tag string, digests []string, versions map[string]publishedVersion) (publishedVersion, bool) {
	if channel == channelLatest {
		target, ok := versions[channelLatest]
		if _, isRelease := parseVersion(tag); !ok || (tag != channelLatest && !isRelease) {
			return publishedVersion{}, false
		}
		return target, tag != channelLatest || isDifferentImage(digests, target)
	}

	current, ok := parseVersion(tag)
	if !ok || (channel != channelBeta && channel != channelStable) {
		return publishedVersion{}, false
	}

	var target publishedVersion
	var newest version
	found := false
	for key, candidate := range versions {
		v, ok := parseVersion(key)
		if !ok || (v.isBeta() && channel == channelStable) {
			continue
		}
		if !found || v.compare(newest) > 0 {
			target, newest, found = candidate, v, true
		}
	}
	if !found {
		return publishedVersion{}, false
	}

	order := newest.compare(current)
	rebuilt := order == 0 && current.isBeta() && isDifferentImage(digests, target)
	return target, order > 0 || rebuilt
}

func isDifferentImage(digests []string, target publishedVersion) bool {
	return len(digests) > 0 && target.ImageSHA256 != "" && !slices.Contains(digests, target.ImageSHA256)
}
