package main

import (
	"reflect"
	"strings"
	"testing"
)

// limitSettings returns the limits that cfg passes to the gateway and the
// runtime, by the variable that sets each.
func limitSettings(cfg config) map[string]int {
	gw, rt := cfg.gatewayConfig(), cfg.runtimeConfig()
	return map[string]int{
		envMaxFrame:           gw.MaxFrame,
		envMaxConns:           gw.MaxConns,
		envMaxSessions:        gw.MaxSessions,
		envMessageRate:        gw.MessageRate,
		envByteRate:           gw.ByteRate,
		envReplayMemoryMB:     gw.ReplayMemory,
		envMaxRooms:           rt.MaxRooms,
		envMaxWASMRooms:       rt.MaxWASMRooms,
		envMaxRoomsPerSession: rt.MaxRoomsPerSession,
		envWASMMemoryMB:       rt.WASMMemoryMB,
	}
}

// TestLoadConfigLimits sets each limit in turn and checks what the gateway
// and the runtime get: its default, a value, off for 0, and for a bad value
// an error that names the variable. The other limits keep their defaults.
func TestLoadConfigLimits(t *testing.T) {
	const refused = 0 // no limit is passed on as 0
	defaults := map[string]int{
		envMaxFrame:           65536,
		envMaxConns:           10000,
		envMaxSessions:        20000,
		envMessageRate:        100,
		envByteRate:           262144,
		envReplayMemoryMB:     512 << 20,
		envMaxRooms:           10000,
		envMaxWASMRooms:       256,
		envMaxRoomsPerSession: 8,
		envWASMMemoryMB:       64,
	}
	load := func(env map[string]string) (config, error) {
		env[envPostgresURL], env[envRedisURL] = "postgres://db", "redis://cache"
		return loadConfig(envMap(env))
	}
	cfg, err := load(map[string]string{})
	if err != nil {
		t.Fatal(err)
	}
	if got := limitSettings(cfg); !reflect.DeepEqual(got, defaults) {
		t.Fatalf("the defaults are %v, want %v", got, defaults)
	}

	type values map[string]int // what the variable holds, and what is passed on
	for name, extra := range map[string]values{
		envMaxFrame:           {"0": refused, "4095": refused, "4096": 4096, "16777216": 16 << 20, "16777217": refused},
		envMaxConns:           {"0": -1, "1": 1},
		envMaxSessions:        {"0": -1, "1": 1},
		envMessageRate:        {"0": -1, "1": 1},
		envByteRate:           {"0": -1, "1": 1},
		envReplayMemoryMB:     {"0": -1, "1": 1 << 20, "9223372036854775807": refused},
		envMaxRooms:           {"0": -1, "1": 1},
		envMaxWASMRooms:       {"0": -1, "1": 1},
		envMaxRoomsPerSession: {"0": -1, "1": 1},
		envWASMMemoryMB:       {"0": refused, "1": 1, "4096": 4096, "4097": refused},
	} {
		t.Run(name, func(t *testing.T) {
			tests := values{"5000000000000000000000": refused, "-1": refused, "many": refused, "1.5": refused, "10s": refused}
			for text, want := range extra {
				tests[text] = want
			}
			for text, want := range tests {
				cfg, err := load(map[string]string{name: text})
				if want == refused {
					if err == nil || !strings.Contains(err.Error(), name) {
						t.Errorf("%q: error %v, want one that names the variable", text, err)
					}
					continue
				}
				if err != nil {
					t.Errorf("%q: %v", text, err)
					continue
				}
				wanted := map[string]int{}
				for k, v := range defaults {
					wanted[k] = v
				}
				wanted[name] = want
				if got := limitSettings(cfg); !reflect.DeepEqual(got, wanted) {
					t.Errorf("%q gives %v, want %v", text, got, wanted)
				}
			}
		})
	}
}

// TestLoadConfigReportsEveryBadLimit checks that one start shows every
// limit to correct.
func TestLoadConfigReportsEveryBadLimit(t *testing.T) {
	_, err := loadConfig(envMap(map[string]string{
		envPostgresURL: "postgres://db", envRedisURL: "redis://cache", envMaxConns: "x", envWASMMemoryMB: "0",
	}))
	if err == nil || !strings.Contains(err.Error(), envMaxConns) || !strings.Contains(err.Error(), envWASMMemoryMB) {
		t.Fatalf("error %v, want both variables named", err)
	}
}
