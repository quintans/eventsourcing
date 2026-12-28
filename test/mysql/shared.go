package mysql

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/quintans/eventsourcing/store/mysql"
	testcontainers "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

type DBConfig struct {
	mysql.DBConfig
}

func (c DBConfig) URL() string {
	return fmt.Sprintf("%s:%s@(%s:%d)/%s?parseTime=true", c.Username, c.Password, c.Host, c.Port, c.Database)
}

// defaultImage is the server of the tests. Set MYSQL_TEST_IMAGE to use another, eg: mysql:8.4
const defaultImage = "mariadb:10.2"

func image() string {
	if img := os.Getenv("MYSQL_TEST_IMAGE"); img != "" {
		return img
	}
	return defaultImage
}

// Flavour is the one that a feed needs for the server of the tests.
func Flavour() string {
	if strings.HasPrefix(image(), "mysql:") {
		return "mysql"
	}
	return "mariadb"
}

func Setup() DBConfig {
	dbConfig := DBConfig{
		mysql.DBConfig{
			Database: "eventsourcing",
			Host:     "localhost",
			Port:     3306,
			Username: "root",
			Password: "example",
		},
	}

	tcpPort := strconv.Itoa(dbConfig.Port)

	// the tests do not close all their connections
	cmd := []string{"--log-bin", "--binlog-format=ROW", "--max-connections=1000"}
	var ready wait.Strategy = wait.ForListeningPort(tcpPort)
	if Flavour() == "mysql" {
		cmd = append(cmd, "--server-id=1")
		// it starts a temporary server first, that does not listen on the port
		ready = wait.ForLog("port: 3306  MySQL Community Server").WithStartupTimeout(2 * time.Minute)
	}

	req := testcontainers.ContainerRequest{
		Image:        image(),
		ExposedPorts: []string{tcpPort + "/tcp"},
		Env: map[string]string{
			"MYSQL_ROOT_PASSWORD": dbConfig.Password,
			"MYSQL_DATABASE":      dbConfig.Database,
		},
		Cmd:        cmd,
		WaitingFor: ready,
	}
	time.Sleep(3 * time.Second)
	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		log.Fatalf("Failed to start container: %s", err)
	}

	ip, err := container.Host(ctx)
	if err != nil {
		log.Fatalf("Failed to get container host: %s", err)
	}

	port, err := container.MappedPort(ctx, tcpPort)
	if err != nil {
		log.Fatalf("Failed to get container port: %s", err)
	}

	dbConfig.Host = ip
	dbConfig.Port = int(port.Num())

	return dbConfig
}
