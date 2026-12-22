package terraform

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/config"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/server"
)

func TestMalformedHCLAndCtyNoPanic(t *testing.T) {
	cases := map[string]string{
		"variable without label": `variable {}`,
		"resource with 1 label":  `resource "azurerm_servicebus_queue" { name = "q" }`,
		"module without label":   `module { source = "./m" }`,
		"module null source":     `module "m" { source = null }`,
		"ip_rules non-iterable": `
resource "azurerm_servicebus_namespace" "ns" {
  name = "orders"
}
resource "azurerm_servicebus_namespace_network_rule_set" "r" {
  namespace_id = azurerm_servicebus_namespace.ns.id
  ip_rules     = "not-a-list"
}`,
		"cmk non-string key": `
resource "azurerm_servicebus_namespace" "ns" {
  name = "orders"
  customer_managed_key {
    key_vault_key_id = ["not-a-string"]
    identity_id      = ["also-not-string"]
  }
}`,
	}
	for name, tf := range cases {
		t.Run(name, func(t *testing.T) {
			dir := writeFiles(t, map[string]string{"main.tf": tf})
			// Must not panic (errors are expected for malformed configs, and non-iterable ip_rules is ignored safely).
			_, err := Load(dir, Options{})
			if name != "ip_rules non-iterable" && err == nil {
				t.Errorf("%s: Load() succeeded, want error", name)
			}
		})
	}
}

func TestCountBoundsAndModuleRecursionDoS(t *testing.T) {
	t.Run("negative count rejected", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{"main.tf": `
resource "azurerm_servicebus_queue" "q" {
  count = -1
  name  = "q-${count.index}"
}`})
		if _, err := Load(dir, Options{}); err == nil || !strings.Contains(err.Error(), "negative") {
			t.Errorf("negative count err = %v, want negative error", err)
		}
	})

	t.Run("excessive count rejected", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{"main.tf": `
resource "azurerm_servicebus_queue" "q" {
  count = 10001
  name  = "q-${count.index}"
}`})
		if _, err := Load(dir, Options{}); err == nil || !strings.Contains(err.Error(), "exceeds maximum") {
			t.Errorf("huge count err = %v, want max cap error", err)
		}
	})

	t.Run("module cycle rejected", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{
			"main.tf": `module "a" { source = "./a" }`,
			"a/main.tf": `module "b" { source = "../b" }`,
			"b/main.tf": `module "a" { source = "../a" }`,
		})
		if _, err := Load(dir, Options{}); err == nil || !strings.Contains(err.Error(), "cycle") {
			t.Errorf("cycle err = %v, want cycle error", err)
		}
	})

	t.Run("module call budget enforced", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{
			"main.tf": `
module "many" {
  source = "./leaf"
  count  = 300
}`,
			"leaf/main.tf": "resource \"azurerm_servicebus_queue\" \"q\" {\n  count = 0\n  name  = \"q\"\n}",
		})
		if _, err := Load(dir, Options{}); err == nil || !strings.Contains(err.Error(), "too many module calls") {
			t.Errorf("budget err = %v, want module call limit error", err)
		}
	})
}

func TestSlashEntityNamesRoundTrip(t *testing.T) {
	in := &config.Config{
		Name: "orders",
		Queues: []server.Queue{
			{Name: "team/orders"},
		},
		Topics: []server.Topic{{
			Name: "team/events",
			Subscriptions: []server.Subscription{{
				Name: "audit",
				Rules: []broker.Rule{
					broker.TrueRule(broker.DefaultRuleName),
					{Name: "only-eu", Filter: broker.RuleFilter{Kind: broker.FilterSQL, SQL: "region = 'eu'"}},
				},
			}},
		}},
		Policies: []auth.Policy{
			{Scope: "team/orders", Name: "qsend", Rights: auth.Send},
			{Scope: "team/events", Name: "tsend", Rights: auth.Send},
		},
		Locks: []broker.Lock{
			{Name: "keep-q", Level: broker.LockCanNotDelete, Scope: "team/orders"},
			{Name: "keep-sub", Level: broker.LockCanNotDelete, Scope: "team/events/subscriptions/audit"},
		},
		Assignments: []server.Assignment{
			{Principal: "p1", Role: auth.RoleSender, Scope: "team/orders"},
		},
	}
	hcl := Export(in)
	dir := writeFiles(t, map[string]string{"main.tf": hcl})
	got := mustLoad(t, dir, Options{}).Config

	if len(got.Queues) != 1 || got.Queues[0].Name != "team/orders" {
		t.Fatalf("queues = %+v", got.Queues)
	}
	if len(got.Topics) != 1 || got.Topics[0].Name != "team/events" || len(got.Topics[0].Subscriptions) != 1 || got.Topics[0].Subscriptions[0].Name != "audit" {
		t.Fatalf("topics = %+v", got.Topics)
	}
	if len(got.Topics[0].Subscriptions[0].Rules) != 2 {
		t.Errorf("rules = %+v, want 2", got.Topics[0].Subscriptions[0].Rules)
	}
	if len(got.Policies) != 2 || got.Policies[0].Scope != "team/orders" || got.Policies[1].Scope != "team/events" {
		t.Errorf("policies = %+v", got.Policies)
	}
	if len(got.Locks) != 2 || got.Locks[0].Scope != "team/orders" || got.Locks[1].Scope != "team/events/subscriptions/audit" {
		t.Errorf("locks = %+v", got.Locks)
	}
	if len(got.Assignments) != 1 || got.Assignments[0].Scope != "team/orders" {
		t.Errorf("assignments = %+v", got.Assignments)
	}
}

func TestExportNilCorrelationMultiKeyAndMixedCaseScopes(t *testing.T) {
	in := &config.Config{
		Name:   "orders",
		Queues: []server.Queue{{Name: "Inbox"}},
		Topics: []server.Topic{{
			Name: "Events",
			Subscriptions: []server.Subscription{{
				Name: "Audit",
				Rules: []broker.Rule{
					{Name: "nil-corr", Filter: broker.RuleFilter{Kind: broker.FilterCorrelation, Correlation: nil}},
				},
			}},
		}},
		Policies:    []auth.Policy{{Scope: "Inbox", Name: "p1", Rights: auth.Listen | auth.Send}},
		Assignments: []server.Assignment{{Principal: "u1", Role: auth.RoleReceiver, Scope: "Inbox"}},
		Locks:       []broker.Lock{{Name: "l1", Level: broker.LockCanNotDelete, Scope: "Events/Subscriptions/Audit"}},
		Encryption: &broker.Encryption{
			KeyVaultKeyIDs:           []string{"https://vault/keys/k1", "https://vault/keys/k2"},
			Identity:                 "/subscriptions/s/identities/i",
			InfrastructureEncryption: true,
		},
	}
	hcl := Export(in)
	for _, want := range []string{`azurerm_servicebus_queue_authorization_rule`, `azurerm_role_assignment`, `azurerm_management_lock`, `https://vault/keys/k1`, `https://vault/keys/k2`} {
		if !strings.Contains(hcl, want) {
			t.Errorf("Export missing %q:\n%s", want, hcl)
		}
	}
	dir := writeFiles(t, map[string]string{"main.tf": hcl})
	got := mustLoad(t, dir, Options{DropDefaultRule: true}).Config
	if got.Encryption == nil || !reflect.DeepEqual(got.Encryption.KeyVaultKeyIDs, []string{"https://vault/keys/k1", "https://vault/keys/k2"}) {
		t.Errorf("encryption round-trip = %+v", got.Encryption)
	}
	if len(got.Policies) != 1 || len(got.Assignments) != 1 || len(got.Locks) != 1 {
		t.Errorf("mixed-case scopes lost on export: policies=%+v assignments=%+v locks=%+v", got.Policies, got.Assignments, got.Locks)
	}
}

func TestEvaluatorRobustness(t *testing.T) {
	t.Run("zero-count expansion updates knownCount", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{"main.tf": `
variable "enabled" { default = false }
locals {
  n = var.enabled ? 1 : 0
}
resource "azurerm_servicebus_queue" "opt" {
  count = local.n
  name  = "opt"
}
resource "azurerm_servicebus_queue" "summary" {
  name = "count-${length(azurerm_servicebus_queue.opt)}"
}`})
		c := mustLoad(t, dir, Options{}).Config
		if len(c.Queues) != 1 || c.Queues[0].Name != "count-0" {
			t.Errorf("queues = %+v, want [count-0]", c.Queues)
		}
	})

	t.Run("child path.root differs from path.module", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{
			"main.tf": `module "sub" { source = "./child" }`,
			"child/main.tf": `
resource "azurerm_servicebus_queue" "q" {
  name = path.root != path.module ? "different" : "same"
}`,
		})
		c := mustLoad(t, dir, Options{}).Config
		if len(c.Queues) != 1 || c.Queues[0].Name != "different" {
			t.Errorf("queues = %+v, want [different]", c.Queues)
		}
	})

	t.Run("glob metacharacters in directory path", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "env[prod]")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "main.tf"), []byte(`
variable "qname" {}
resource "azurerm_servicebus_queue" "q" { name = var.qname }`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "x.auto.tfvars"), []byte(`qname = "from-auto"`), 0o644); err != nil {
			t.Fatal(err)
		}
		c := mustLoad(t, dir, Options{}).Config
		if len(c.Queues) != 1 || c.Queues[0].Name != "from-auto" {
			t.Errorf("queues = %+v, want [from-auto]", c.Queues)
		}
	})

	t.Run("nested network_rule_set public_network_access_enabled = false", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{"main.tf": `
resource "azurerm_servicebus_namespace" "ns" {
  name = "orders"
  network_rule_set {
    public_network_access_enabled = false
  }
}`})
		c := mustLoad(t, dir, Options{}).Config
		found := false
		for _, f := range c.Unsupported {
			if f.Feature.ID == "private-link" {
				found = true
			}
		}
		if !found {
			t.Errorf("nested network_rule_set public_network_access_enabled = false not reported: %+v", c.Unsupported)
		}
	})
}
