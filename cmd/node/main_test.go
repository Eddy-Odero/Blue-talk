package main

import (
	"reflect"
	"testing"
)

func TestFlagValuesFromEnv(t *testing.T) {
	t.Setenv("BLUETALK_PEERS", " node-b=host-b:7001, node-c=host-c:7002 ")
	got, err := flagValuesFromEnv("BLUETALK_PEERS")
	if err != nil {
		t.Fatalf("flagValuesFromEnv() error = %v", err)
	}
	want := []string{"node-b=host-b:7001", "node-c=host-c:7002"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("flagValuesFromEnv() = %#v, want %#v", got, want)
	}
}

func TestFlagValuesFromEnvRejectsEmptyEntries(t *testing.T) {
	for _, value := range []string{"", " ", "node-b=host:7001,", ",node-b=host:7001", "node-b=host:7001,,node-c=host:7002"} {
		t.Setenv("BLUETALK_ROUTES", value)
		got, err := flagValuesFromEnv("BLUETALK_ROUTES")
		if value == "" || value == " " {
			if err != nil || len(got) != 0 {
				t.Fatalf("flagValuesFromEnv(%q) = %#v, %v; want no entries and no error", value, got, err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("flagValuesFromEnv(%q) error = nil, want empty-entry validation", value)
		}
	}
}
