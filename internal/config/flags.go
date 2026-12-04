package config

import (
	"flag"
	"os"
)

// EnvString registers an overridable flag without printing credentials from
// the environment in the flag set's default values or help output.
func EnvString(flags *flag.FlagSet, name, usage string, variables ...string) *string {
	value := flags.String(name, "", usage)
	for _, variable := range variables {
		if v := os.Getenv(variable); v != "" {
			*value = v
			break
		}
	}
	return value
}
