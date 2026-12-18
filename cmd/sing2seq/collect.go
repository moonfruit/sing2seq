package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/moonfruit/sing2seq/internal/traffic"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badjson"
	"github.com/spf13/pflag"
)

type collectFlags struct {
	Details                  bool
	APIURL, APITag, Database string
	Interval, StatusInterval time.Duration
	QueueBytes               uint64
	MaxActive                int
}

func (o *RunCmd) bindConfig(f *pflag.FlagSet) {
	f.StringArrayVarP(&o.Config, "config", "c", nil, "sing-box configuration file path")
	f.StringArrayVarP(&o.ConfigDirectory, "config-directory", "C", nil, "sing-box configuration directory path")
	f.StringVarP(&o.Directory, "directory", "D", "", "sing-box working directory")
}
func (o *RunCmd) bindTraffic(f *pflag.FlagSet) {
	o.bindConfig(f)
	f.BoolVar(&o.Details, "traffic-details", false, "include process paths and user names on closed connections")
	f.StringVar(&o.APIURL, "api-url", "", "sing-box gRPC URL (secret from SING_BOX_API_SECRET)")
	f.StringVar(&o.APITag, "api-tag", "", "select an API service by tag")
	f.StringVar(&o.Database, "traffic-db", "", "traffic checkpoint and pending events database")
	f.DurationVar(&o.Interval, "traffic-interval", 2*time.Second, "connection update interval")
	f.DurationVar(&o.StatusInterval, "status-interval", 0, "optional status interval, e.g. 10s")
	f.Uint64Var(&o.QueueBytes, "queue-bytes", 256<<20, "maximum pending traffic payload bytes")
	f.IntVar(&o.MaxActive, "max-active", 32768, "maximum tracked connections (1-32768)")
}

type configPaths struct {
	files, dirs []string
	dir         string
	help        bool
}

func (o *RunCmd) paths(args []string) (configPaths, error) {
	var extra RunCmd
	var p configPaths
	flags := pflag.NewFlagSet("sing-box", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.ParseErrorsAllowlist.UnknownFlags = true
	// Without a registered help flag pflag returns ErrHelp before it
	// considers UnknownFlags. Only the child should interpret its help.
	flags.BoolVarP(&p.help, "help", "h", false, "")
	extra.bindConfig(flags)
	if err := flags.Parse(args); err != nil {
		return p, err
	}
	p.files = append(slices.Clone(o.Config), extra.Config...)
	p.dirs = append(slices.Clone(o.ConfigDirectory), extra.ConfigDirectory...)
	p.dir = o.Directory
	if flags.Changed("directory") {
		p.dir = extra.Directory
	}
	return p, nil
}
func readStdin(files []string) ([]byte, error) {
	if slices.Contains(files, "stdin") {
		return io.ReadAll(os.Stdin)
	}
	return nil, nil
}

type service struct {
	Type, Tag, Listen, Secret string
	Port                      uint16 `json:"listen_port"`
	TLS                       struct{ Enabled bool }
}

// Mirror sing-box's working directory, lexical file order, extended JSON
// and array merge rules, without importing the core or building a Router.
func (o *RunCmd) discover(args []string, stdin []byte) (traffic.Endpoint, error) {
	var out traffic.Endpoint
	if o.APIURL != "" {
		return traffic.Endpoint{URL: o.APIURL, Secret: os.Getenv("SING_BOX_API_SECRET")}, nil
	}
	p, err := o.paths(args)
	if err != nil {
		return out, err
	}
	resolve := func(name string) string {
		if filepath.IsAbs(name) {
			return name
		}
		return filepath.Join(p.dir, name)
	}
	files := p.files
	if len(files)+len(p.dirs) == 0 {
		files = []string{"config.json"}
	}
	for _, d := range p.dirs {
		entries, err := os.ReadDir(resolve(d))
		if err != nil {
			return out, err
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
				files = append(files, filepath.Join(d, entry.Name()))
			}
		}
	}
	sort.Strings(files)
	var merged json.RawMessage
	for _, name := range files {
		raw := stdin
		if name != "stdin" {
			raw, err = os.ReadFile(resolve(name))
			if err != nil {
				return out, err
			}
		}
		merged, err = badjson.MergeJSON(context.Background(), raw, merged, false)
		if err != nil {
			return out, fmt.Errorf("cannot merge sing-box config %q", name)
		}
	}
	var cfg struct{ Services []service }
	if err = json.Unmarshal(merged, &cfg); err != nil {
		return out, errors.New("cannot parse sing-box services")
	}
	for _, v := range cfg.Services {
		if v.Type != "api" || (o.APITag != "" && o.APITag != v.Tag) {
			continue
		}
		if out.URL != "" {
			return traffic.Endpoint{}, errors.New("multiple API services, select one with --api-tag")
		}
		if v.Port == 0 {
			return out, errors.New("missing API listen_port, provide --api-url")
		}
		switch v.Listen {
		case "", "0.0.0.0":
			v.Listen = "127.0.0.1"
		case "::":
			v.Listen = "::1"
		}
		scheme := "http"
		if v.TLS.Enabled {
			scheme = "https"
		}
		out.URL = scheme + "://" + net.JoinHostPort(v.Listen, strconv.Itoa(int(v.Port)))
		out.Secret = v.Secret
		if secret, ok := os.LookupEnv("SING_BOX_API_SECRET"); ok {
			out.Secret = secret
		}
	}
	if out.URL == "" {
		return out, errors.New("no matching sing-box API service, configure services[].type api or --api-url")
	}
	return out, nil
}

func (o *RunCmd) prepare() {
	if o.Instance == "" {
		o.Instance, _ = os.Hostname()
	}
	if o.APIKey == "" {
		o.APIKey = os.Getenv("SEQ_API_KEY")
	}
}
func (o *RunCmd) collect(ctx context.Context, args []string, stdin []byte, reload <-chan struct{}) error {
	name := o.Database
	if name == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return err
		}
		name = filepath.Join(dir, "sing2seq", fmt.Sprintf("traffic-%x.db", sha256.Sum256([]byte(o.Instance))))
	}
	return traffic.Run(ctx, traffic.Options{
		Stopping: o.stopping.Load,
		Discover: func() (traffic.Endpoint, error) { return o.discover(args, stdin) },
		Instance: o.Instance, Database: name, SeqURL: o.URL, Key: o.APIKey, Insecure: o.Insecure, Details: o.Details,
		Interval: o.Interval, StatusInterval: o.StatusInterval, MaxActive: o.MaxActive, QueueBytes: o.QueueBytes,
	}, reload)
}

func (o *RunCmd) standalone() error {
	o.prepare()
	stdin, err := readStdin(o.Config)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	reload := make(chan struct{}, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-hup:
				select {
				case reload <- struct{}{}:
				default:
				}
			}
		}
	}()
	return o.collect(ctx, nil, stdin, reload)
}
