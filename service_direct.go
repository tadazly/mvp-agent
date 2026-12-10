//go:build !darwin

package main

import (
	"context"
	"net"
	"os"
	"os/exec"
)

func launchService(_ context.Context, bin string, argv []string, dir string) error {
	cmd := exec.Command(bin, argv...)
	background(cmd)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "MVP_AGENT_HOME="+dir)
	if err := cmd.Start(); err != nil {
		return err
	}
	go cmd.Wait()
	return nil
}

func peerDial(d *net.Dialer) func(context.Context, string, string) (net.Conn, error) {
	return d.DialContext
}
