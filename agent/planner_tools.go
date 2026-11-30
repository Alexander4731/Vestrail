package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Alexander4731/Vestrail/internal/rootio"
	actool "github.com/Autumn-27/norma/tool"
)

func plannerReadTool() actool.CoreTool {
	return actool.Build(actool.Spec{
		Name: "Read", Description: "读取当前任务目录内的产物文件，支持按行分页。",
		Schema:   obj(map[string]any{"file_path": str("任务目录内的文件路径"), "offset": intp("起始行，默认 1"), "limit": intp("最多读取的行数")}, "file_path"),
		ReadOnly: func(json.RawMessage) bool { return true },
		Run: func(ctx context.Context, raw json.RawMessage, tc *actool.ToolContext) (actool.Result, error) {
			var in struct {
				Path   string `json:"file_path"`
				Offset int    `json:"offset"`
				Limit  int    `json:"limit"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf(err.Error()), nil
			}
			if tc == nil || tc.WorkingDir == "" {
				return actool.Errorf("任务目录不可用"), nil
			}
			if filepath.IsAbs(in.Path) {
				relative, err := filepath.Rel(tc.WorkingDir, in.Path)
				if err != nil {
					return actool.Errorf("产物必须位于当前任务目录内"), nil
				}
				in.Path = relative
			}
			if err := ctx.Err(); err != nil {
				return actool.Result{}, err
			}
			root, err := os.OpenRoot(tc.WorkingDir)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			defer root.Close()
			data, err := rootio.ReadFile(root, in.Path, rootio.MaxFileBytes)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			lines := strings.Split(string(data), "\n")
			start := min(len(lines), max(1, in.Offset)-1)
			limit := min(2000, in.Limit)
			if limit <= 0 {
				limit = 2000
			}
			var out strings.Builder
			for index, line := range lines[start:min(len(lines), start+limit)] {
				fmt.Fprintf(&out, "%d\t%s\n", start+index+1, line)
			}
			return actool.Text(out.String()), nil
		},
	})
}
