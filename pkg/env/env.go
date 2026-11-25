package env

import "os"

// Get returns the environment variable k, or def if unset.
func Get(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
