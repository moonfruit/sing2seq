package main

import (
	"bufio"
	"io"
	"regexp"
	"time"

	"github.com/moonfruit/sing2seq/clef"
	"github.com/moonfruit/sing2seq/seq"
	"github.com/spf13/pflag"
)

type Pipe struct {
	Instance     string
	URL          string
	APIKey       string
	Insecure     bool
	Timestamp    bool
	DisableColor bool
}

func (p *Pipe) Bind(flags *pflag.FlagSet) {
	flags.StringVar(&p.Instance, "instance", "", "instance name for log correlation")
	flags.StringVarP(&p.URL, "url", "u", "", "Seq base URL; if empty, write CLEF JSON to stdout")
	flags.StringVarP(&p.APIKey, "api-key", "k", "", "Seq API key")
	flags.BoolVar(&p.Insecure, "insecure", false, "skip TLS verification")
	flags.BoolVar(&p.Timestamp, "timestamp", false, "include timestamp in pretty stderr output")
	flags.BoolVar(&p.DisableColor, "disable-color", false, "disable color in pretty stderr output")
}

// Run reads sing-box stderr from r line-by-line, parses each line, and fans events
// out via a clef.Bus to:
//   - pretty renderer (always, stderr)
//   - either seq.Sink (when URL != "") or stdoutSink (URL == "")
//
// sing2seq's own diagnostics also flow through the same emitter+bus with
// Source="sing2seq". Returns the last sink error (if any) on shutdown.
func (p *Pipe) Run(r io.Reader) error {
	bus := clef.NewBus(256)
	em := clef.NewEmitter(clef.EmitterConfig{Source: "sing2seq", MinLevel: clef.LevelInfo, Bus: bus})

	bus.Subscribe(newPrettyRenderer(p.Timestamp, p.DisableColor))

	// drainSink runs BEFORE bus.Close (seq mode: sk.Close drains pending HTTP
	// queue; late diagnostics emitted during drain still flow to bus → pretty).
	// flushSink runs AFTER bus.Close (stdout mode: bus must drive Deliver calls
	// into the bufio.Writer before we Flush it).
	var drainSink func() error
	var flushSink func()
	if p.URL == "" {
		stdout := newStdoutSink()
		bus.Subscribe(stdout)
		flushSink = stdout.Flush
	} else {
		sk := seq.NewSink(seq.Config{
			URL: p.URL, APIKey: p.APIKey, Insecure: p.Insecure,
			Emitter: em,
		})
		sk.Start()
		subscription := bus.Subscribe(clef.SubscriberFunc{
			MatchFn:   func(*clef.Event) bool { return true },
			DeliverFn: func(e *clef.Event) { sk.Submit(e) },
		})
		drainSink = func() error { subscription.Unsubscribe(); return sk.Close() }
	}

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		if ev := p.parse(scanner.Text()); ev != nil {
			em.PublishExternal(ev)
		}
	}

	var sinkErr error
	if drainSink != nil {
		sinkErr = drainSink()
	}
	bus.Close()
	if flushSink != nil {
		flushSink()
	}
	return sinkErr
}

var relativePrefix = regexp.MustCompile(`^(TRACE|DEBUG|INFO|WARN|ERROR|FATAL|PANIC)\[\d+\] (.*)$`)

// Keep the public parser's behavior for consumers of unstructured logs.
// When correlating an instance, timestamp relative sing-box logs at receipt.
func (p *Pipe) parse(line string) *clef.Event {
	ev := clef.ParseSingBoxLine(line)
	if ev == nil || p.Instance == "" {
		return ev
	}
	if value, ok := ev.Get("Raw"); ok {
		if match := relativePrefix.FindStringSubmatch(value.(string)); match != nil {
			ev = clef.ParseSingBoxLine(time.Now().Format("-0700 2006-01-02 15:04:05.000000 ") + match[1] + " " + match[2])
		}
	}
	ev.Set("Instance", p.Instance)
	return ev
}
