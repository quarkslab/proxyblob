package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestListenerSessionDurationConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{
		{``, true}, {`,"session_duration":"2h"`, true},
		{`,"session_duration":"0s"`, false}, {`,"session_duration":"-1h"`, false},
		{`,"session_duration":"1ms"`, false}, {`,"session_duration":"nonsense"`, false},
		{`,"session_duration":7200`, false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			data := `{"listeners":[{"name":"duration","driver":"azblob","address":"https://account.invalid","storage_account":"account","storage_account_key":"key"` + tc.value + `}]}`
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := LoadConfig(path)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v error=%v", tc.valid, err)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	listener := `{"name":"%s","driver":"azblob","address":"https://account.invalid","storage_account":"account","storage_account_key":"key"}`
	one := func(name string) string { return strings.Replace(listener, "%s", name, 1) }
	for _, tc := range []struct {
		name, data string
		valid      bool
	}{
		{"one listener", `{"listeners":[` + one("a") + `]}`, true},
		{"no listeners", `{"listeners":[]}`, false},
		{"duplicate names", `{"listeners":[` + one("a") + `,` + one("a") + `]}`, false},
		{"bad log level", `{"log_level":"loud","listeners":[` + one("a") + `]}`, false},
		{"log level any case", `{"log_level":"WARN","listeners":[` + one("a") + `]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadConfig(path); (err == nil) != tc.valid {
				t.Fatalf("valid=%v error=%v", tc.valid, err)
			}
		})
	}
}
