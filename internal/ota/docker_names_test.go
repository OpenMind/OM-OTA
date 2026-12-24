package ota

import (
	"regexp"
	"strings"
	"testing"
)

func TestNameFilterMatchesExactName(t *testing.T) {
	re := regexp.MustCompile(strings.TrimPrefix(nameFilter("sensor"), "name="))

	for _, name := range []string{"sensor", "/sensor"} {
		if !re.MatchString(name) {
			t.Errorf("expected %q to match", name)
		}
	}

	for _, name := range []string{"my_sensor", "/my_sensor", "sensor_2", "xsensor"} {
		if re.MatchString(name) {
			t.Errorf("expected %q not to match", name)
		}
	}
}
