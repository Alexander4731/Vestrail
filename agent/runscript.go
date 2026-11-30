package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/internal/rootio"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/permission"
	actool "github.com/Autumn-27/norma/tool"
)

type runScriptInput struct {
	Path        string   `json:"path"`
	Content     string   `json:"content"`
	Interpreter string   `json:"interpreter"`
	Args        []string `json:"args"`
	TimeoutMS   int      `json:"timeout_ms"`
}

func shellWord(word string) string {
	if runtime.GOOS == "windows" {
		return "'" + strings.ReplaceAll(word, "'", "''") + "'"
	}
	return "'" + strings.ReplaceAll(word, "'", "'\"'\"'") + "'"
}

func resolveScript(raw json.RawMessage) (runScriptInput, string, error) {
	var in runScriptInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return in, "", err
	}
	if !filepath.IsLocal(in.Path) || in.Path == "." || strings.ContainsAny(in.Path, "\x00\r\n") {
		return in, "", fmt.Errorf("path 必须为工作目录内的相对文件路径")
	}
	in.Path = filepath.Clean(in.Path)
	if runtime.GOOS == "windows" && strings.ContainsAny(in.Path, "‘’‚‛\"") {
		return in, "", fmt.Errorf("当前 Windows shell 无法安全传递含特殊引号的路径")
	}
	if in.Content == "" {
		return in, "", fmt.Errorf("content 不能为空")
	}
	if in.Interpreter == "" {
		switch strings.ToLower(filepath.Ext(in.Path)) {
		case ".py":
			in.Interpreter = "python3"
			if runtime.GOOS == "windows" {
				in.Interpreter = "python"
			}
		case ".js", ".mjs":
			in.Interpreter = "node"
		case ".rb":
			in.Interpreter = "ruby"
		case ".ps1":
			in.Interpreter = "pwsh"
			if runtime.GOOS == "windows" {
				in.Interpreter = "powershell"
				if strings.EqualFold(strings.TrimSuffix(filepath.Base(actool.ActiveWindowsShell()), ".exe"), "pwsh") {
					in.Interpreter = "pwsh"
				}
			}
		default:
			in.Interpreter = "bash"
		}
	}
	base := strings.ToLower(in.Interpreter)
	if runtime.GOOS == "windows" {
		base = strings.TrimSuffix(base, ".exe")
	}
	switch base {
	case "python", "python3", "node", "ruby", "bash", "sh", "powershell", "pwsh":
		in.Interpreter = base
	default:
		return in, "", fmt.Errorf("解释器不在允许列表中")
	}
	if in.TimeoutMS <= 0 {
		in.TimeoutMS = 120000
	}
	if in.TimeoutMS > 600000 {
		in.TimeoutMS = 600000
	}
	prefix := ""
	if runtime.GOOS == "windows" {
		prefix = "& "
	}
	command := prefix + shellWord(in.Interpreter)
	if base == "powershell" || base == "pwsh" {
		command += " -NoProfile -NonInteractive -File"
	}
	command += " " + shellWord("."+string(filepath.Separator)+in.Path)
	for _, arg := range in.Args {
		if strings.ContainsAny(arg, "\x00\r\n") {
			return in, "", fmt.Errorf("脚本参数不能包含 NUL 或换行")
		}
		if runtime.GOOS == "windows" && strings.ContainsAny(arg, "‘’‚‛\"") {
			return in, "", fmt.Errorf("当前 Windows shell 无法安全传递含特殊引号的参数")
		}
		command += " " + shellWord(arg)
	}
	return in, command, nil
}

type runScriptTool struct{ actool.CoreTool }

func (r *runScriptTool) ReviewInput(raw json.RawMessage) (json.RawMessage, bool, error) {
	in, command, err := resolveScript(raw)
	if err != nil {
		return nil, true, err
	}
	description, err := json.Marshal(map[string]any{"command": command, "path": in.Path, "content": in.Content, "interpreter": in.Interpreter, "timeout_ms": in.TimeoutMS})
	return description, true, err
}

func NewRunScriptTool() actool.CoreTool {
	return &runScriptTool{actool.Build(actool.Spec{
		Name: "RunScript", Description: "在当前工作目录写入脚本并前台执行，原始输出留档。默认按后缀选择解释器，支持 args 和 timeout_ms。分批扫描脚本可输出一行 JSON {\"schema\":\"vestrail.batch.v1\",\"scope\":\"...\",\"range_start\":N,\"range_end\":M,\"valid\":true,\"precondition_ok\":true,\"attempted\":X,\"unique_covered\":Y,\"positive\":Z} 供引擎自动计入有效覆盖进展；复用旧结果文件时须验证 valid=true && precondition_ok=true，禁止仅凭文件存在 SKIP。",
		Schema: obj(map[string]any{"path": str("相对脚本路径"), "content": str("完整脚本内容"), "interpreter": str("可选解释器名称"), "args": map[string]any{"type": "array", "items": str("单个参数")}, "timeout_ms": intp("超时毫秒，默认120000，最多600000")}, "path", "content"),
		Permissions: func(ctx context.Context, raw json.RawMessage, pc permission.Context) permission.Decision {
			in, command, err := resolveScript(raw)
			if err != nil {
				return permission.Denied(err.Error())
			}
			for _, text := range []string{command, in.Content} {
				body, _ := json.Marshal(map[string]string{"command": text})
				if decision := actool.NewBash().CheckPermissions(ctx, body, pc); decision.Behavior == permission.Deny {
					return decision
				}
			}
			return permission.AskUser("write and execute script: " + command)
		},
		Run: runScript,
	})}
}

func runScript(ctx context.Context, raw json.RawMessage, tc *actool.ToolContext) (actool.Result, error) {
	in, command, err := resolveScript(raw)
	if err != nil {
		return actool.Errorf(err.Error()), nil
	}
	if tc == nil || tc.WorkingDir == "" {
		return actool.Errorf("RunScript 需要工作目录"), nil
	}
	if ctx.Err() != nil {
		return actool.Errorf("执行已取消"), nil
	}
	root, err := os.OpenRoot(tc.WorkingDir)
	if err != nil {
		return actool.Errorf(err.Error()), nil
	}
	defer root.Close()
	if err := rootio.WriteFile(root, in.Path, []byte(in.Content), 0o700); err != nil {
		return actool.Errorf(err.Error()), nil
	}
	_ = root.Close()
	if ctx.Err() != nil {
		return actool.Errorf("脚本已保存，执行已取消"), nil
	}
	if tc.Tasks == nil {
		body, _ := json.Marshal(map[string]any{"command": command, "timeout_ms": in.TimeoutMS})
		return actool.NewBash().Call(ctx, body, tc)
	}
	task, finished, output, runErr := tc.Tasks.RunForeground(ctx, actool.SpawnSpec{Command: command, Kind: actool.KindBash, WorkingDir: tc.WorkingDir, Description: "RunScript " + in.Path, Env: tc.Env, ExecutionContext: tc.ExecutionContext}, time.Duration(in.TimeoutMS)*time.Millisecond)
	if task == nil {
		return actool.Errorf("脚本已保存，启动失败：" + fmt.Sprint(runErr)), nil
	}
	defer tc.Tasks.Forget(task.ID)
	if !finished {
		tc.Tasks.Kill(task.ID)
		select {
		case <-task.Done():
		case <-time.After(5 * time.Second):
			return actool.Errorf("脚本进程的终止尚未确认，请核验执行记录"), nil
		}
		output, _ = tc.Tasks.Output(task.ID, 0)
		if runErr == nil {
			runErr = fmt.Errorf("script timed out after %dms", in.TimeoutMS)
		}
	}
	info, _ := tc.Tasks.Get(task.ID)
	// RunForeground returns only a tail. Read the closed output file before
	// Forget removes it so batch coverage and the archive include every record.
	fullOutput, err := os.ReadFile(info.OutputPath)
	if err != nil {
		return actool.Errorf("脚本已退出，但完整输出读取失败：" + err.Error()), nil
	}
	output = string(fullOutput)
	if runErr == nil && info.Status != actool.TaskFailed {
		if preview, merged := kernel.CompactBatchOutput(output); len(output) > 4096 && merged {
			output = actool.CapturePreview(tc, output, preview)
		} else {
			output = actool.Capture(tc, output)
		}
	} else {
		output = actool.Capture(tc, output)
	}
	if runErr != nil {
		return actool.Errorf(output + "\n" + runErr.Error()), nil
	}
	if info.Status == actool.TaskFailed {
		return actool.Errorf(fmt.Sprintf("%s\n[exit code %d]", output, info.ExitCode)), nil
	}
	return actool.Text(output), nil
}
