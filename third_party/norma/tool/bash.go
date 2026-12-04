package tool

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/Autumn-27/norma/permission"
)

// catastrophicBash matches a small set of irreversibly destructive commands
// that are hard-denied regardless of mode (NFR-10). This is a safety floor, not
// a full sandbox — hosts should still gate Bash via CanUseTool.
var catastrophicBash = []*regexp.Regexp{
	regexp.MustCompile(`\brm\s+(-[a-zA-Z]*\s+)*-[a-zA-Z]*[rf][a-zA-Z]*\s+(-[a-zA-Z]+\s+)*/(\s|$)`), // rm -rf /
	regexp.MustCompile(`:\s*\(\s*\)\s*\{\s*:\s*\|\s*:\s*&\s*\}\s*;`),                               // fork bomb
	regexp.MustCompile(`\bmkfs\.\w+\s+/dev/`),                                                      // format a device
	regexp.MustCompile(`\bdd\b[^\n]*\bof=/dev/(sd|nvme|hd)`),                                       // overwrite a disk
}

// disallowedAutoBackground lists commands that must never be silently moved to
// the background on timeout.
var disallowedAutoBackground = []string{"sleep"}

// NewBash builds the Bash tool: run a shell command with a timeout, optionally in
// the background.
func NewBash() CoreTool {
	props := map[string]any{
		"command":    map[string]any{"type": "string", "description": "The shell command to execute."},
		"timeout_ms": map[string]any{"type": "integer", "description": "Timeout in ms (default 120000, max 600000)."},
	}
	desc := "Executes a shell command in the working directory and returns combined stdout and stderr. Use for running tests, builds, package managers, and git. Prefer the dedicated file tools (Read/Glob/Grep/LS) for file search and reading."
	prompt := bashPromptForPlatform(runtime.GOOS, ActiveWindowsShell())
	if !BackgroundTasksDisabled() {
		props["run_in_background"] = map[string]any{
			"type":        "boolean",
			"description": "Run in the background and return immediately; read its output later with TaskOutput or Read, and you are notified when it completes. A foreground command that exceeds its timeout is also moved to the background automatically.",
		}
		desc += " Set run_in_background to return immediately and read the output later."
	}
	return Build(Spec{
		Name:        "Bash",
		Description: desc,
		Prompt:      prompt,
		Schema: map[string]any{
			"type":       "object",
			"properties": props,
			"required":   []any{"command"},
		},
		Permissions: bashPermissions,
		Run:         runBash,
	})
}

func bashPromptForPlatform(goos, winShell string) string {
	if goos != "windows" {
		return "The command runs through bash, so you are not limited to one command: chain steps with && or ;, use pipes, and pass multi-line scripts or heredocs. For anything beyond a simple one-liner — loops, parsing, string/JSON handling, HTTP logic, computation — prefer writing a short script (Python, Node, shell, etc.) and executing it rather than forcing everything into a single command. A timeout (default 120s, max 600s) applies. Avoid commands needing interactive input."
	}
	if winShell == "pwsh" {
		return "The command runs through PowerShell 7 (pwsh) on Windows with $ErrorActionPreference='Stop' by default (use -ErrorAction SilentlyContinue or try/catch for expected non-fatal errors). You may chain steps with &&, ||, or ; and use pipes, but do NOT use bash heredocs (<<EOF); use PowerShell here-strings (@' ... '@) or write a script file (Python/Node/PS1 via Write or RunScript) for multi-line logic. Prefer native Glob/Grep/Read tools for file searching. A timeout (default 120s, max 600s) applies. Avoid commands needing interactive input."
	}
	return "The command runs through Windows PowerShell 5.1 (powershell.exe) with $ErrorActionPreference='Stop' by default (use -ErrorAction SilentlyContinue or try/catch for expected non-fatal errors). Do NOT use '&&', '||', or bash heredocs (<<EOF); chain statements with ';' or 'if ($?) { ... }', and write a script file (Python/Node/PS1 via Write or RunScript) for any multi-line logic. Prefer native Glob/Grep/Read tools for file searching. A timeout (default 120s, max 600s) applies. Avoid commands needing interactive input."
}

func bashPermissions(_ context.Context, input json.RawMessage, _ permission.Context) permission.Decision {
	var in struct {
		Command string `json:"command"`
	}
	_ = json.Unmarshal(input, &in)
	for _, re := range catastrophicBash {
		if re.MatchString(in.Command) {
			return permission.Denied("denied: command appears irreversibly destructive and is blocked by the safety floor")
		}
	}
	return permission.AskUser("run shell command: " + in.Command)
}

func runBash(ctx context.Context, input json.RawMessage, tc *ToolContext) (Result, error) {
	var in struct {
		Command         string `json:"command"`
		TimeoutMS       int    `json:"timeout_ms"`
		RunInBackground bool   `json:"run_in_background"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return Result{}, err
	}
	if strings.TrimSpace(in.Command) == "" {
		return Errorf("Error: command is required"), nil
	}
	timeout := 120 * time.Second
	if in.TimeoutMS > 0 {
		timeout = time.Duration(in.TimeoutMS) * time.Millisecond
		if timeout > 600*time.Second {
			timeout = 600 * time.Second
		}
	}

	// Background-capable path: requires a task manager on the context.
	if tc != nil && tc.Tasks != nil && !BackgroundTasksDisabled() {
		return runBashManaged(ctx, tc, in.Command, timeout, in.RunInBackground)
	}
	// Fallback: synchronous execution (unchanged legacy behavior).
	return runBashSync(ctx, tc, prepareShellCommand(in.Command), timeout)
}

// runBashManaged runs the command through the task manager, supporting explicit
// background launch and timeout auto-backgrounding.
func runBashManaged(ctx context.Context, tc *ToolContext, command string, timeout time.Duration, explicitBG bool) (Result, error) {
	spec := SpawnSpec{Command: prepareShellCommand(command), Kind: KindBash, WorkingDir: tc.WorkingDir, Description: short(command), Env: tc.Env, ExecutionContext: tc.ExecutionContext}

	if explicitBG {
		t, err := tc.Tasks.Spawn(spec)
		if err != nil {
			return Errorf("Error: failed to start background command: " + err.Error()), nil
		}
		tc.Tasks.Background(t.ID)
		return Text(fmt.Sprintf(
			"Running in background as %s. Output file: %s\nUse TaskOutput{task_id:%q} or Read to read its output; you are notified when it completes.",
			t.ID, t.OutputPath, t.ID)), nil
	}

	t, finished, output, err := tc.Tasks.RunForeground(ctx, spec, timeout)
	if err != nil {
		if t != nil {
			tc.Tasks.Forget(t.ID)
		}
		return Errorf(Capture(tc, output) + "\nError: " + err.Error()), nil
	}
	if finished {
		info, _ := tc.Tasks.Get(t.ID)
		tc.Tasks.Forget(t.ID)
		if info.Status == TaskFailed {
			if strings.TrimSpace(output) == "" {
				output = "(no output)"
			}
			return Errorf(fmt.Sprintf("%s\n\n[exit code %d]", Capture(tc, output), info.ExitCode)), nil
		}
		if strings.TrimSpace(output) == "" {
			output = "(command produced no output)"
		}
		return Text(Capture(tc, output)), nil
	}

	// Timed out while still running.
	if autoBackgroundAllowed(command) {
		tc.Tasks.Background(t.ID)
		return Text(fmt.Sprintf(
			"Command still running after %s; moved to background as %s. Output file: %s\nUse TaskOutput{task_id:%q} to read its output; you are notified when it completes.",
			timeout, t.ID, t.OutputPath, t.ID)), nil
	}
	out, _ := tc.Tasks.Output(t.ID, 0)
	tc.Tasks.Kill(t.ID)
	select {
	case <-t.done:
	case <-time.After(5 * time.Second):
	}
	tc.Tasks.Forget(t.ID)
	return Errorf(Capture(tc, out) + fmt.Sprintf("\n\n[command timed out after %s]", timeout)), nil
}

// runBashSync reuses the owned-process manager without exposing background jobs.
// Raw output streams to disk rather than growing an unbounded bytes.Buffer.
func runBashSync(ctx context.Context, tc *ToolContext, command string, timeout time.Duration) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Errorf(fmt.Sprintf("\n\n[failed to run: %v]", err)), nil
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	manager, err := NewManager("sync-" + rand.Text())
	if err != nil {
		return Errorf(fmt.Sprintf("\n\n[failed to run: %v]", err)), nil
	}
	defer manager.Cleanup()
	spec := SpawnSpec{Command: command, Kind: KindBash}
	if tc != nil {
		spec.WorkingDir, spec.Env, spec.ExecutionContext = tc.WorkingDir, tc.Env, tc.ExecutionContext
	}
	task, finished, _, runErr := manager.RunForeground(cctx, spec, timeout)
	if task == nil {
		return Errorf(fmt.Sprintf("\n\n[failed to run: %v]", runErr)), nil
	}
	if !finished {
		manager.Kill(task.ID)
		select {
		case <-task.done:
		case <-time.After(5 * time.Second):
			return Errorf(fmt.Sprintf(unconfirmedSyncOutputNotice, task.OutputPath)), nil
		}
	}
	out, captureErr := captureFile(tc, task.OutputPath)
	if captureErr != nil {
		info, _ := manager.Get(task.ID)
		return Errorf(out + fmt.Sprintf("\n\n[command exit code %d; output archiving failed]\n[output-archive-failed] Full raw output was not saved: %v", info.ExitCode, captureErr)), nil
	}
	if cctx.Err() == context.DeadlineExceeded {
		return Errorf(out + fmt.Sprintf("\n\n[command timed out after %s]", timeout)), nil
	}
	if runErr != nil {
		return Errorf(fmt.Sprintf("%s\n\n[failed to run: %v]", out, runErr)), nil
	}
	info, _ := manager.Get(task.ID)
	if info.Status != TaskCompleted {
		if out == "" {
			out = "(no output)"
		}
		if task.oversize {
			return Errorf(out + "\n\n[command output exceeded the managed limit; process terminated, archived output may be incomplete]"), nil
		}
		return Errorf(fmt.Sprintf("%s\n\n[exit code %d]", out, info.ExitCode)), nil
	}
	if strings.TrimSpace(out) == "" {
		out = "(command produced no output)"
	}
	return Text(out), nil
}

const unconfirmedSyncOutputNotice = "[process exit not confirmed; temporary raw output path: %s (may be incomplete or removed by later cleanup)]"

// autoBackgroundAllowed reports whether a timed-out command may be moved to the
// background instead of being killed.
func autoBackgroundAllowed(command string) bool {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return false
	}
	base := fields[0]
	if i := strings.LastIndexAny(base, "/\\"); i >= 0 {
		base = base[i+1:]
	}
	for _, d := range disallowedAutoBackground {
		if base == d {
			return false
		}
	}
	return true
}
