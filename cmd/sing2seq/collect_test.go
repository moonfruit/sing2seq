package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestDiscovery(t *testing.T) {
	t.Setenv("SING_BOX_API_SECRET", "")
	if err := os.Unsetenv("SING_BOX_API_SECRET"); err != nil {
		t.Fatal(err)
	}
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, "a.json"), []byte(`{ // comment
 "services":[{"type":"api","listen":"::","listen_port":9876,"secret":"x","tag":"one","tls":{"enabled":true}}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	o := RunCmd{Directory: d, ConfigDirectory: []string{"."}}
	cfg, err := o.discover(nil, nil)
	if err != nil || cfg.URL != "https://[::1]:9876" || cfg.Secret != "x" {
		t.Fatal(err, cfg.URL)
	}
	args := []string{"--config=stdin"}
	content := []byte(`{"services":[{"type":"api","tag":"two","listen":"0.0.0.0","listen_port":8080}]}`)
	if _, err = o.discover(args, content); err == nil {
		t.Fatal("ambiguous services accepted")
	}
	o.APITag = "two"
	cfg, err = o.discover(args, content)
	if err != nil || cfg.URL != "http://127.0.0.1:8080" || cfg.Secret != "" {
		t.Fatal(cfg.URL, err)
	}
	o.APIURL = "https://remote:443"
	o.APITag = ""
	cfg, err = o.discover(nil, nil)
	if err != nil || cfg.Secret != "" || cfg.URL != o.APIURL {
		t.Fatal("secret forwarded to override")
	}
}
func TestRunConfigLifetime(t *testing.T) {
	o := &RunCmd{Pipe: Pipe{Timestamp: true}}
	args, cleanup, err := o.buildRunArgs(nil, configPaths{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	i := len(args) - 2
	if i < 0 {
		t.Fatal(args)
	}
	name := args[i+1]
	if b, err := os.ReadFile(name); err != nil || !strings.Contains(string(b), "timestamp") {
		t.Fatal(err)
	}
	if !slices.Contains(args, "config.json") {
		t.Fatal("timestamp override shadowed default config")
	}
	cleanup()
	if _, err := os.Stat(name); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestForwardHelp(t *testing.T) {
	for _, help := range []string{"-h", "--help"} {
		args := []string{help, "-c", "box.json"}
		o := &RunCmd{Pipe: Pipe{Timestamp: true}, Collect: true}
		p, err := o.paths(args)
		if err != nil || !p.help || !slices.Equal(p.files, []string{"box.json"}) {
			t.Fatalf("forwarded flags: %+v, err=%v", p, err)
		}
		got, cleanup, err := o.buildRunArgs(args, p)
		if err != nil {
			t.Fatal(err)
		}
		cleanup()
		if !slices.Equal(got, append([]string{"run"}, args...)) {
			t.Fatalf("failed to preserve help or discover config: %v", got)
		}
	}
}

func TestRelativeLogID(t *testing.T) {
	pipe := Pipe{Instance: "device"}
	ev := pipe.parse("\x1b[36mINFO\x1b[0m[0002] [4294967295 0ms] inbound/mixed[local]: inbound connection from 127.0.0.1:1220")
	id, _ := ev.Get("ConnectionId")
	if data, err := json.Marshal(id); err != nil || string(data) != "4294967295" {
		t.Fatalf("expected numeric log ID, got %T(%v), %v", id, id, err)
	}
	if instance, _ := ev.Get("Instance"); instance != "device" {
		t.Fatal(instance)
	}
}
