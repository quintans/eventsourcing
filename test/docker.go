package test

import (
	"context"
	"log"
	"os"
	"os/exec"
	"time"

	"github.com/google/uuid"
)

// DockerCompose starts an isolated test stack and returns its teardown function.
func DockerCompose(path, service string, env map[string]string) func() {
	project := "eventsourcing-" + service + "-" + uuid.NewString()
	run := func(args ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-p", project, "-f", path}, args...)...)
		cmd.Env = os.Environ()
		for key, value := range env {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	cleanup := func() {
		if err := run("down", "--volumes"); err != nil {
			log.Printf("Removing %s: %v", project, err)
		}
	}
	if err := run("up", "--wait"); err != nil {
		cleanup()
		log.Panicf("Starting %s: %v", project, err)
	}
	return cleanup
}
