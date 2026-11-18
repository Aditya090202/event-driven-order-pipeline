// Package config reads settings from environment variables with local defaults.
package config

import "os"

// Brokers is the Kafka bootstrap address (Redpanda from docker-compose).
func Brokers() string { return Env("KAFKA_BROKERS", "localhost:19092") }

// DatabaseURL is the Postgres connection string from docker-compose.
func DatabaseURL() string {
	return Env("DATABASE_URL", "postgres://orders:orders@localhost:5432/orders?sslmode=disable")
}

// Env returns the variable's value, or def when it's unset or empty.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
