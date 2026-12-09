package main

import (
	"database/sql"
	"log"

	infraconfig "github.com/Git-cjc/pulsefeed/internal/infra/config"
	infradatabase "github.com/Git-cjc/pulsefeed/internal/infra/database"
	migration "github.com/Git-cjc/pulsefeed/internal/infra/persistence/migration"

	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
)

const configPath = "./configs/config.yaml"

func main() {
	cfg, err := infraconfig.LoadConfig(configPath)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	sqlDB, err := infradatabase.New(cfg.Database)
	if err != nil {
		log.Fatalf("init database failed: %v", err)
	}
	defer closeSQL(sqlDB)

	gormDB, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		log.Fatalf("init gorm failed: %v", err)
	}
	if err := migration.AutoMigrate(gormDB); err != nil {
		log.Fatalf("auto migrate failed: %v", err)
	}
	log.Println("database migration completed")
}

func closeSQL(db *sql.DB) {
	if db != nil {
		_ = db.Close()
	}
}
