package infraconfig

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigOverridesSensitiveValuesFromEnvironment(t *testing.T) {
	t.Setenv("PULSEFEED_JWT_SECRET", "jwt-from-environment")
	t.Setenv("PULSEFEED_INTERNAL_TOKEN", "internal-token-from-environment")
	t.Setenv("PULSEFEED_DATABASE_PASSWORD", "database-password-from-environment")
	t.Setenv("PULSEFEED_RABBITMQ_URL", "amqp://runtime-user:runtime-password@rabbitmq:5672/")

	path := filepath.Join(t.TempDir(), "config.yaml")
	content := []byte(`
port: 8080
jwt:
  secret: yaml-jwt-secret
  access_ttl: 15m
internal:
  token: yaml-internal-token
database:
  host: mysql
  port: 3306
  user: root
  password: yaml-database-password
  name: PulseFeed
redis:
  addr: redis:6379
rabbitmq:
  url: amqp://yaml-user:yaml-password@rabbitmq:5672/
`)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.JWT.Secret != "jwt-from-environment" {
		t.Fatalf("jwt secret = %q, want environment override", cfg.JWT.Secret)
	}
	if cfg.Internal.Token != "internal-token-from-environment" {
		t.Fatalf("internal token = %q, want environment override", cfg.Internal.Token)
	}
	if cfg.Database.Password != "database-password-from-environment" {
		t.Fatalf("database password = %q, want environment override", cfg.Database.Password)
	}
	if cfg.RabbitMQ.URL != "amqp://runtime-user:runtime-password@rabbitmq:5672/" {
		t.Fatalf("rabbitmq url = %q, want environment override", cfg.RabbitMQ.URL)
	}
}
