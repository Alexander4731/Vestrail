//go:build !windows

package tool

import (
	"os"
	"os/exec"
	"syscall"
)

// setDetached puts the child in its own process group so it survives the
// per-turn context and can be killed as a whole tree.
func setDetached(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

type taskProcessTree struct{ process *os.Process }

func startTaskProcess(cmd *exec.Cmd) (*taskProcessTree, error) {
	setDetached(cmd)
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &taskProcessTree{process: cmd.Process}, nil
}

func (p *taskProcessTree) release() {}
func (p *taskProcessTree) kill()    { treeKill(p.process) }

// treeKill terminates the process group, falling back to the lone process.
func treeKill(p *os.Process) {
	if err := syscall.Kill(-p.Pid, syscall.SIGKILL); err != nil {
		_ = p.Kill()
	}
}
