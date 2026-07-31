package main

import (
	"os"
	"os/exec"
)

const composeFile = "deploy/docker-compose.yml"

func compose(args ...string) error {
	full := append([]string{"compose", "-f", composeFile}, args...)
	cmd := exec.Command("docker", full...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func composeUp() error   { return compose("up", "-d") }
func composeDown() error { return compose("down", "-v") }

func dockerKill(container string) error    { return exec.Command("docker", "kill", container).Run() }
func dockerStart(container string) error   { return exec.Command("docker", "start", container).Run() }
func dockerPause(container string) error   { return exec.Command("docker", "pause", container).Run() }
func dockerUnpause(container string) error { return exec.Command("docker", "unpause", container).Run() }
