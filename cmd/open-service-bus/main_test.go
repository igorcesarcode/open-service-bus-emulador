package main

import (
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/config"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/server"
)

func TestAddEntities(t *testing.T) {
	session := broker.DefaultProperties(broker.KindQueue)
	session.RequiresSession = true
	declared := func() server.Options {
		return server.Options{
			Queues: []server.Queue{{Name: "replies", Properties: session}},
			Topics: []server.Topic{{
				Name:          "orders",
				Subscriptions: []server.Subscription{{Name: "audit", Properties: session}},
			}},
		}
	}
	tests := []struct {
		name                 string
		queues, topics, subs []string
		want                 server.Options
	}{
		{
			name:   "flags keep declared properties",
			queues: []string{"Replies", "results", "results"},
			topics: []string{"orders"},
			subs:   []string{"ORDERS/audit", "orders/billing", "events/all"},
			want: server.Options{
				Queues: []server.Queue{{Name: "replies", Properties: session}, {Name: "results"}},
				Topics: []server.Topic{
					{Name: "orders", Subscriptions: []server.Subscription{{Name: "audit", Properties: session}, {Name: "billing"}}},
					{Name: "events", Subscriptions: []server.Subscription{{Name: "all"}}},
				},
			},
		},
		{
			name: "no flags",
			want: declared(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := declared()
			if err := addEntities(&opts, tt.queues, tt.topics, tt.subs); err != nil {
				t.Fatalf("addEntities() error: %v", err)
			}
			if diff := cmp.Diff(tt.want, opts); diff != "" {
				t.Errorf("addEntities() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAddEntitiesInvalidSubscription(t *testing.T) {
	for _, s := range []string{"orders", "/audit", "orders/"} {
		var opts server.Options
		if err := addEntities(&opts, nil, nil, []string{s}); err == nil {
			t.Errorf("addEntities(-subscription %q) succeeded, want error", s)
		}
	}
}

func TestApplyEnv(t *testing.T) {
	newSet := func() (*flag.FlagSet, *string, *int, *bool, *[]string) {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		db := fs.String("db", "", "")
		partitions := fs.Int("partitions", 16, "")
		portal := fs.Bool("portal", true, "")
		var queues []string
		fs.Func("queue", "", appendNames(&queues))
		fs.Bool("mcp-readonly", false, "")
		return fs, db, partitions, portal, &queues
	}

	t.Run("fills the flags left out", func(t *testing.T) {
		t.Setenv("OSB_DB", "/data/osb.db")
		t.Setenv("OSB_PARTITIONS", "4")
		t.Setenv("OSB_PORTAL", "false")
		t.Setenv("OSB_QUEUE", "orders, payments")
		fs, db, partitions, portal, queues := newSet()
		if err := fs.Parse(nil); err != nil {
			t.Fatal(err)
		}
		if err := applyEnv(fs); err != nil {
			t.Fatal(err)
		}
		if *db != "/data/osb.db" || *partitions != 4 || *portal || !cmp.Equal(*queues, []string{"orders", "payments"}) {
			t.Errorf("db=%q partitions=%d portal=%v queues=%v", *db, *partitions, *portal, *queues)
		}
	})

	t.Run("a flag beats its variable", func(t *testing.T) {
		t.Setenv("OSB_DB", "/from/env.db")
		fs, db, _, _, _ := newSet()
		if err := fs.Parse([]string{"-db", "/from/flag.db"}); err != nil {
			t.Fatal(err)
		}
		if err := applyEnv(fs); err != nil {
			t.Fatal(err)
		}
		if *db != "/from/flag.db" {
			t.Errorf("db = %q, want the flag's", *db)
		}
	})

	t.Run("a bad value names the variable", func(t *testing.T) {
		t.Setenv("OSB_PARTITIONS", "many")
		fs, _, _, _, _ := newSet()
		fs.Parse(nil)
		err := applyEnv(fs)
		if err == nil || !strings.Contains(err.Error(), "OSB_PARTITIONS") {
			t.Errorf("applyEnv() error = %v, want one naming OSB_PARTITIONS", err)
		}
	})

	t.Run("mcp flags keep their own handling", func(t *testing.T) {
		t.Setenv("OSB_MCP_READONLY", "true")
		fs, _, _, _, _ := newSet()
		fs.Parse(nil)
		if err := applyEnv(fs); err != nil {
			t.Fatal(err)
		}
		if fs.Lookup("mcp-readonly").Value.String() != "false" {
			t.Error("applyEnv set an mcp flag")
		}
	})
}

func TestAddrStringNilSafe(t *testing.T) {
	if got := addrString(nil); got != "" {
		t.Errorf("addrString(nil) = %q, want empty", got)
	}
	a := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5672}
	if got := addrString(a); got != "127.0.0.1:5672" {
		t.Errorf("addrString(tcp) = %q, want 127.0.0.1:5672", got)
	}
}

func TestApplyConfigLocalAuthIsolation(t *testing.T) {
	cfg := &config.Config{
		Namespaces: []*config.Config{
			{Name: "primary", LocalAuthDisabled: true},
			{Name: "secondary", LocalAuthDisabled: false},
		},
	}

	// Default namespace local_auth_enabled = false must not disable local auth
	// on sibling namespaces.
	var opts server.Options
	applyConfig(&opts, cfg, "", false, false)
	if !opts.DisableLocalAuth {
		t.Error("default namespace DisableLocalAuth = false, want true")
	}
	if len(opts.Namespaces) != 1 || opts.Namespaces[0].DisableLocalAuth {
		t.Errorf("secondary namespace DisableLocalAuth = %+v, want false", opts.Namespaces)
	}

	// Global CLI -disable-local-auth must disable local auth on every namespace.
	cfg2 := &config.Config{
		Namespaces: []*config.Config{
			{Name: "primary", LocalAuthDisabled: false},
			{Name: "secondary", LocalAuthDisabled: false},
		},
	}
	var opts2 server.Options
	applyConfig(&opts2, cfg2, "", true, false)
	if !opts2.DisableLocalAuth || len(opts2.Namespaces) != 1 || !opts2.Namespaces[0].DisableLocalAuth {
		t.Errorf("CLI -disable-local-auth did not apply to all namespaces: def=%v others=%+v", opts2.DisableLocalAuth, opts2.Namespaces)
	}
}

func TestRunStartErrorAndExportSkipsPprof(t *testing.T) {
	// -export must exit cleanly without starting pprof even if -pprof is invalid.
	exportDir := filepath.Join(t.TempDir(), "out")
	if err := run([]string{"-export", exportDir, "-pprof", "256.256.256.256:99999", "-queue", "orders"}); err != nil {
		t.Fatalf("run(-export) error: %v", err)
	}
	if _, err := os.Stat(filepath.Join(exportDir, "Config.json")); err != nil {
		t.Errorf("Config.json not written: %v", err)
	}

	// All listeners disabled causes srv.Start() to fail and close cleanly.
	if err := run([]string{"-listen", "", "-amqp-addr", "", "-http-addr", ""}); err == nil {
		t.Error("run() with no listeners succeeded, want error")
	}
}

func TestServePprofLifecycle(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	stop, err := servePprof("127.0.0.1:0", logger)
	if err != nil {
		t.Fatalf("servePprof() error: %v", err)
	}
	if err := stop(); err != nil {
		t.Fatalf("stopPprof() error: %v", err)
	}
}
