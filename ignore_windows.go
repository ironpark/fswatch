//go:build windows

package fswatch

import (
	"os/exec"
	"syscall"
)

func configureGitCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}
