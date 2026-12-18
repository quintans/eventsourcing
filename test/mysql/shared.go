package mysql

import (
	"context"
	"fmt"
	"log"
	"strconv"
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

	req := testcontainers.ContainerRequest{
		Image:        "mariadb:10.2",
		ExposedPorts: []string{tcpPort + "/tcp"},
		Env: map[string]string{
			"MYSQL_ROOT_PASSWORD": dbConfig.Password,
			"MYSQL_DATABASE":      dbConfig.Database,
		},
		Cmd:        []string{"--log-bin", "--binlog-format=ROW"},
		WaitingFor: wait.ForListeningPort(tcpPort),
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
