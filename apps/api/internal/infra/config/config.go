package infraconfig

import (
	"errors"
	"os"
	"strings"

	"github.com/goccy/go-yaml"
)

var ErrEmptyConfigPath = errors.New("config file path is empty")
var ErrReadConfigFailed = errors.New("read config file failed")
var ErrUnmarshalConfigFailed = errors.New("unmarshal config failed")

// LoadConfig 读取 YAML 配置文件，并反序列化为应用启动配置。
func LoadConfig(path string) (*Config, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, ErrEmptyConfigPath
	}

	content, err := os.ReadFile(path)
	if err != nil {
		return nil, ErrReadConfigFailed
	}
	cfg := &Config{}
	if err := yaml.Unmarshal(content, cfg); err != nil {
		return nil, ErrUnmarshalConfigFailed
	}
	applySensitiveEnvironmentOverrides(cfg)

	// 这里不做复杂默认值填充，让配置问题尽早在启动阶段暴露。
	return cfg, nil
}

func applySensitiveEnvironmentOverrides(cfg *Config) {
	if cfg == nil {
		return
	}
	if value, ok := os.LookupEnv("PULSEFEED_JWT_SECRET"); ok {
		cfg.JWT.Secret = value
	}
	if value, ok := os.LookupEnv("PULSEFEED_INTERNAL_TOKEN"); ok {
		cfg.Internal.Token = value
	}
	if value, ok := os.LookupEnv("PULSEFEED_DATABASE_PASSWORD"); ok {
		cfg.Database.Password = value
	}
	if value, ok := os.LookupEnv("PULSEFEED_RABBITMQ_URL"); ok {
		cfg.RabbitMQ.URL = value
	}
}
