//go:build !windows

package fswatch

import "os/exec"

func configureGitCmd(*exec.Cmd) {}
