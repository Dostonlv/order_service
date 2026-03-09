//go:build migrate

package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"

	"gitlab.com/swiftorder/order_service/config"
	"gitlab.com/swiftorder/order_service/pkg/logger"
)

const (
	_defaultAttempts = 20
	_defaultTimeout  = time.Second
)

func init() {
	cfg := config.Load()
	log := logger.New(cfg.LogLevel, "migrate")

	password := url.QueryEscape(cfg.PostgresPassword)
	databaseURL := fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
		cfg.PostgresUser, password, cfg.PostgresHost, cfg.PostgresPort, cfg.PostgresDatabase)
	if !strings.Contains(databaseURL, "sslmode=") {
		databaseURL += "?sslmode=disable"
	}

	migrationsPath := os.Getenv("MIGRATIONS_PATH")
	if migrationsPath == "" {
		migrationsPath = "file://migrations"
	}

	var (
		attempts = _defaultAttempts
		err      error
		m        *migrate.Migrate
	)

	for attempts > 0 {
		m, err = migrate.New(migrationsPath, databaseURL)
		if err == nil {
			break
		}
		log.Warn("Migrate: postgres connecting, retrying", logger.Int("attempts_left", attempts), logger.Error(err))
		time.Sleep(_defaultTimeout)
		attempts--
	}

	if err != nil {
		log.Fatal("Migrate: postgres connect error", logger.Error(err))
	}
	defer m.Close()

	if err = m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		log.Fatal("Migrate: up error", logger.Error(err))
	}
	if errors.Is(err, migrate.ErrNoChange) {
		log.Info("Migrate: no change")
		return
	}
	log.Info("Migrate: up success")
}
