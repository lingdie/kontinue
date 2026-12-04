package config

import (
	"bytes"
	"flag"
	"strings"
	"testing"
)

func TestEnvFlagPrecedenceAndHelpRedaction(t *testing.T) {
	t.Setenv("TEST_CATALOG_URL", "fixture-secret")
	t.Setenv("TEST_CATALOG_ADDR", "legacy-fixture")
	f := flag.NewFlagSet("fixture", flag.ContinueOnError)
	v := EnvString(f, "redis-addr", "endpoint", "TEST_CATALOG_URL", "TEST_CATALOG_ADDR")
	if *v != "fixture-secret" {
		t.Fatal("URL did not take precedence")
	}
	var help bytes.Buffer
	f.SetOutput(&help)
	f.PrintDefaults()
	if strings.Contains(help.String(), *v) {
		t.Fatal("help disclosed the environment default")
	}
	if err := f.Parse([]string{"-redis-addr="}); err != nil || *v != "" {
		t.Fatal("explicit flag did not override environment")
	}
}
