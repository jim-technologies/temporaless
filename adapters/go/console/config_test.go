package console

import (
	"testing"
	"time"

	"github.com/jim-technologies/temporaless/adapters/go/console/configv1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestValidateConfigProtovalidate(t *testing.T) {
	valid := func() *configv1.ConsoleConfig {
		return &configv1.ConsoleConfig{
			Listen: "127.0.0.1:8080",
			Authentication: &configv1.Authentication{
				Mode: &configv1.Authentication_Loopback{Loopback: &configv1.Loopback{}},
			},
			Stores: []*configv1.Store{{
				Id:         "engine",
				Namespaces: []string{"default"},
				Backend: &configv1.Store_Filesystem{
					Filesystem: &configv1.FilesystemBackend{Root: "/var/lib/records"},
				},
				OverdueGrace: durationpb.New(2 * time.Minute),
			}},
		}
	}

	if err := ValidateConfig(valid()); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*configv1.ConsoleConfig)
	}{
		{
			name:   "missing listen",
			mutate: func(c *configv1.ConsoleConfig) { c.Listen = "" },
		},
		{
			name:   "missing authentication",
			mutate: func(c *configv1.ConsoleConfig) { c.Authentication = nil },
		},
		{
			name:   "missing authentication mode",
			mutate: func(c *configv1.ConsoleConfig) { c.Authentication.Mode = nil },
		},
		{
			name:   "empty stores",
			mutate: func(c *configv1.ConsoleConfig) { c.Stores = nil },
		},
		{
			name:   "duplicate store namespaces",
			mutate: func(c *configv1.ConsoleConfig) { c.Stores[0].Namespaces = []string{"default", "default"} },
		},
		{
			name:   "non-positive overdue_grace",
			mutate: func(c *configv1.ConsoleConfig) { c.Stores[0].OverdueGrace = durationpb.New(-time.Second) },
		},
		{
			name: "invalid openfga api_url",
			mutate: func(c *configv1.ConsoleConfig) {
				c.Authentication.Openfga = &configv1.OpenFga{ApiUrl: "not a url", StoreId: "s1"}
			},
		},
		{
			name:   "limits out of bounds",
			mutate: func(c *configv1.ConsoleConfig) { c.Limits = &configv1.Limits{MaxPageSize: 10001} },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(cfg)
			if err := ValidateConfig(cfg); err == nil {
				t.Fatalf("expected protovalidate error for %s", tc.name)
			}
		})
	}
}
