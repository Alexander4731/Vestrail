package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"
)

const closeBudget = 3 * time.Second

type stdioCloser struct {
	cmd      *exec.Cmd
	stdin    io.Closer
	scope    *processScope
	readDone <-chan struct{}
	once     sync.Once
	err      error
}

func (s *stdioCloser) Close() error {
	s.once.Do(func() { s.err = s.close() })
	return s.err
}

func (s *stdioCloser) close() (result error) {
	deadline := time.Now().Add(closeBudget)
	defer func() { result = errors.Join(result, s.scope.release()) }()
	result = s.scope.observeMembers(deadline)
	stdinDone := make(chan error, 1)
	go func() { stdinDone <- s.stdin.Close() }()
	select {
	case <-s.readDone:
	case <-time.After(200 * time.Millisecond):
	}
	// On Unix, do not reap the group leader until after the last signal:
	// its unreaped PID pins the group identity, even if it already exited.
	killErr := s.scope.terminate()
	if killErr != nil {
		result = errors.Join(result, fmt.Errorf("mcp scope %d: terminate: %w", s.cmd.Process.Pid, killErr))
	}
	waited := make(chan error, 1)
	go func() { waited <- s.cmd.Wait() }()
	select {
	case err := <-waited:
		if err != nil && !(killErr == nil && expectedForcedExit(err)) {
			result = errors.Join(result, fmt.Errorf("mcp process %d: wait: %w", s.cmd.Process.Pid, err))
		}
	case <-time.After(time.Until(deadline)):
		return errors.Join(result, fmt.Errorf("mcp process %d: exit not confirmed", s.cmd.Process.Pid))
	}
	select {
	case err := <-stdinDone:
		if !errors.Is(err, os.ErrClosed) {
			result = errors.Join(result, err)
		}
	case <-time.After(time.Until(deadline)):
		return errors.Join(result, errors.New("mcp: stdin close not confirmed"))
	}
	for {
		empty, err := s.scope.empty()
		if err != nil {
			return errors.Join(result, fmt.Errorf("mcp scope %d: observe: %w", s.cmd.Process.Pid, err))
		}
		if empty {
			return result
		}
		if time.Now().After(deadline) {
			return errors.Join(result, fmt.Errorf("mcp scope %d: exit not confirmed", s.cmd.Process.Pid))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// NewStdioClient starts a locally owned plugin. Only the platform startup
// environment and this plugin's explicit settings are passed to the child.
func NewStdioClient(ctx context.Context, server, command string, env map[string]string, args ...string) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.Command(command, args...)
	var err error
	cmd.Env, err = pluginEnvironment(env)
	if err != nil {
		return nil, err
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		cmd.Stdin.(*os.File).Close()
		return nil, err
	}
	scope, err := startScoped(cmd)
	if err != nil {
		stdin.Close()
		stdout.Close()
		// A platform setup failure can precede cmd.Start, which normally
		// closes the child ends of these pipes.
		cmd.Stdin.(*os.File).Close()
		cmd.Stdout.(*os.File).Close()
		return nil, err
	}
	conn := newConn(stdout, stdin)
	c := &Client{server: server, conn: conn, closer: &stdioCloser{cmd: cmd, stdin: stdin, scope: scope, readDone: conn.closeCh}}
	if err := c.initialize(ctx); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

// newClientWithConn builds a Client over an arbitrary transport (used by tests).
func newClientWithConn(ctx context.Context, server string, r io.Reader, w io.Writer, closer io.Closer) (*Client, error) {
	c := &Client{server: server, conn: newConn(r, w), closer: closer}
	if err := c.initialize(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}
