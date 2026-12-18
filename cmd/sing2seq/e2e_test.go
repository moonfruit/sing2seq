package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Opt in with paths to freshly built binaries. All endpoints are loopback.
func TestNativeCollection(t *testing.T) {
	binary, box := os.Getenv("SING2SEQ_TEST_BINARY"), os.Getenv("SING2SEQ_TEST_BOX")
	if binary == "" || box == "" {
		t.Skip("requires sing2seq and sing-box binaries")
	}
	t.Run("run", func(t *testing.T) { testNative(t, binary, box, false) })
	t.Run("collect", func(t *testing.T) { testNative(t, binary, box, true) })
}

func testNative(t *testing.T, binary, box string, standalone bool) {
	port := func() int {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().(*net.TCPAddr).Port
	}
	apiPort, proxyPort := port(), port()
	for apiPort == proxyPort {
		proxyPort = port()
	}
	dir := t.TempDir()
	config := fmt.Sprintf(`{
 "log":{"level":"info"},
 "services":[{"type":"api","listen":"127.0.0.1","listen_port":%d,"secret":"test-only"}],
 "inbounds":[{"type":"mixed","tag":"local","listen":"127.0.0.1","listen_port":%d}],
 "outbounds":[{"type":"direct","tag":"test-out"}],
 "route":{"rules":[{"inbound":"local","outbound":"test-out"}]}
 }`, apiPort, proxyPort)
	if err := os.WriteFile(filepath.Join(dir, "box.json"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var data []map[string]any
	var raw bytes.Buffer
	received := make(chan struct{}, 1)
	seq := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		body, _ := io.ReadAll(r.Body)
		raw.Write(body)
		raw.WriteByte('\n')
		dec := json.NewDecoder(bytes.NewReader(body))
		for dec.More() {
			var event map[string]any
			if err := dec.Decode(&event); err != nil {
				t.Error(err)
				return
			}
			data = append(data, event)
			if event["EventID"] == "collector_started" {
				select {
				case received <- struct{}{}:
				default:
				}
			}
		}
		w.WriteHeader(201)
	}))
	defer seq.Close()
	payload := strings.Repeat("x", 64<<10)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, payload)
	}))
	defer target.Close()
	args := []string{"--instance", "e2e", "--status-interval", "300ms", "--traffic-interval", "100ms", "-u", seq.URL, "--traffic-db", filepath.Join(dir, "test.db"), "-C", dir}
	if standalone {
		core := exec.Command(box, "run", "-C", dir)
		if err := core.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = core.Process.Signal(syscall.SIGTERM); _ = core.Wait() }()
		args = append([]string{"collect"}, args...)
	} else {
		args = append([]string{"run", "--collect", "-p", box, "--disable-color"}, args...)
	}
	cmd := exec.Command(binary, args...)
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "SING_BOX_API_SECRET=") && !strings.HasPrefix(v, "SEQ_API_KEY=") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		err := cmd.Wait()
		mu.Lock()
		for _, r := range data {
			if r["EventID"] == "collector_gap" && r["Reason"] == "subscription_interrupted" {
				t.Errorf("gap on exit: %v", r["Reason"])
			}
		}
		mu.Unlock()
		if err != nil || t.Failed() {
			t.Log(err, stderr.String())
		}
	}()
	select {
	case <-received:
	case <-time.After(10 * time.Second):
		t.Fatal("no subscription")
	}
	if standalone {
		if err := cmd.Process.Signal(syscall.SIGHUP); err != nil {
			t.Fatal(err)
		}
		select {
		case <-received:
		case <-time.After(8 * time.Second):
			t.Fatal("no resubscription after SIGHUP")
		}
	}
	proxy, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", proxyPort))
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy), DisableKeepAlives: true}, Timeout: 4 * time.Second}
	res, err := client.Get(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || string(body) != payload {
		t.Fatal(err, len(body))
	}
	for until := time.Now().Add(6 * time.Second); time.Now().Before(until); {
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		var closed map[string]any
		var status bool
		logs := map[any]bool{}
		for _, r := range data {
			if r["Instance"] != "e2e" {
				continue
			}
			switch r["Source"] {
			case "sing-box":
				logs[r["ConnectionId"]] = true
			case "sing-box-traffic":
				if r["EventID"] == "connection_closed" {
					closed = r
				}
			case "sing-box-status":
				status = true
			}
		}
		if status && closed != nil && closed["ConnectionId"] != nil && (standalone || logs[closed["ConnectionId"]]) {
			if standalone && len(logs) > 0 {
				mu.Unlock()
				t.Fatal("duplicate log stream")
			}
			defer mu.Unlock()
			if closed["Complete"] != true || closed["Outbound"] != "test-out" || closed["Rule"] == "final" || closed["DownloadBytes"].(float64) < float64(len(payload)) || closed["DownloadDelta"] != closed["DownloadBytes"] {
				t.Fatalf("unexpected close: %v", closed)
			}
			if path := os.Getenv("SING2SEQ_TEST_CAPTURE"); path != "" && !standalone {
				if err := os.WriteFile(path, raw.Bytes(), 0600); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("tracker with log ID; downloaded %v bytes, rule %s, outbound %s", closed["DownloadBytes"], closed["Rule"], closed["Outbound"])
			return
		}
		mu.Unlock()
	}
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("missing correlated close and status: %s", raw.String())
}
