package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFollowingFanoutBatchDefaultAndOverride(t *testing.T) {
	const defaultBatch = 2000
	if got := DefaultLocalConfig().FollowingFanout.BatchSize; got != defaultBatch {
		t.Fatalf("local default batch = %d, want %d", got, defaultBatch)
	}
	for _, tc := range []struct {
		name string
		yaml string
		want int
	}{
		{"default", "{}\n", defaultBatch},
		{"explicit", "following_fanout:\n  batch_size: 500\n", 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.FollowingFanout.BatchSize; got != tc.want {
				t.Fatalf("loaded batch = %d, want %d", got, tc.want)
			}
		})
	}
}
