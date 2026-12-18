package ota

import (
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestContainersToStop(t *testing.T) {
	tests := []struct {
		cn   string
		want []string
	}{
		{"sensor", []string{"sensor", "om1_sensor"}},
		{"video_processor", []string{"video_processor", "om1_video_processor"}},
		{"orchestrator", []string{"orchestrator"}},
	}
	for _, tt := range tests {
		t.Run(tt.cn, func(t *testing.T) {
			if got := containersToStop(tt.cn); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNameFilterMatchesExactName(t *testing.T) {
	re := regexp.MustCompile(strings.TrimPrefix(nameFilter("sensor"), "name="))

	for _, name := range []string{"sensor", "/sensor"} {
		if !re.MatchString(name) {
			t.Errorf("expected %q to match", name)
		}
	}

	for _, name := range []string{"om1_sensor", "/om1_sensor", "sensor_2", "xsensor"} {
		if re.MatchString(name) {
			t.Errorf("expected %q not to match", name)
		}
	}
}
