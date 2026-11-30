package server

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"
)

// Workspace file manager — browse / view / edit / download / upload / delete the
// shared work dir (s.m.dir), where all agents write their artifacts. Every path is
// confined to the work dir root (traversal via ".." is neutralised). All routes sit
// behind requireAuth (see Handler()).

const (
	maxWorkspaceRead   = 2 << 20   // 2 MiB: files bigger than this aren't inlined for view/edit (download instead)
	maxWorkspaceUpload = 512 << 20 // 512 MiB per upload request
)

// wsResolve validates a path for os.Root operations. The returned name is local
// to the opened root; no caller resolves it with an ordinary filesystem open.
func (s *Server) wsResolve(rel string) (string, bool) {
	rel = strings.TrimSpace(rel)
	if rel == "" {
		rel = "."
	}
	if !filepath.IsLocal(rel) || workspacePrivatePath(rel) {
		return "", false
	}
	// os.Root confines traversal but follows links inside the root. Reject link
	// aliases too, so a public alias cannot expose a private state directory.
	if s.m != nil {
		resolved, err := filepath.EvalSymlinks(filepath.Join(s.m.dir, rel))
		if err == nil {
			local, err := filepath.Rel(s.m.dir, resolved)
			if err != nil || !filepath.IsLocal(local) || workspacePrivatePath(local) {
				return "", false
			}
		}
	}
	return filepath.Clean(rel), true
}

func (s *Server) wsRel(rel string) string {
	if rel == "." {
		return ""
	}
	return filepath.ToSlash(rel)
}

func (s *Server) wsRoot(w http.ResponseWriter) *os.Root {
	root, err := os.OpenRoot(s.m.dir)
	if err != nil {
		writeErr(w, 500, "工作区不可用")
		return nil
	}
	return root
}

type wsEntry struct {
	CanDelete bool   `json:"can_delete"`
	ReadOnly  bool   `json:"readonly"`
	Name      string `json:"name"`
	Path      string `json:"path"`
	Dir       bool   `json:"dir"`
	Size      int64  `json:"size"`
	MTime     int64  `json:"mtime"` // unix millis
}

// GET /api/workspace/list?path=<rel>
func (s *Server) wsList(w http.ResponseWriter, r *http.Request) {
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	abs, ok := s.wsResolve(r.URL.Query().Get("path"))
	if !ok {
		writeErr(w, 400, "非法路径")
		return
	}
	dir, info, err := workspaceOpen(root, abs)
	if err != nil {
		workspaceReadError(w, err)
		return
	}
	defer dir.Close()
	if !info.IsDir() {
		writeErr(w, 400, "不是目录")
		return
	}
	ents, err := dir.ReadDir(-1)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	out := make([]wsEntry, 0, len(ents))
	parentReadOnly := workspaceReadOnly(root, abs)
	managed := workspaceManagedFiles(root)
	for _, e := range ents {
		if workspaceManagedPath(filepath.Join(abs, e.Name())) || workspacePrivatePath(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil || info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 || workspaceSameManaged(info, managed) {
			continue
		}
		readOnly := parentReadOnly
		out = append(out, wsEntry{
			ReadOnly:  readOnly,
			CanDelete: !workspaceDeletionProtected(filepath.Join(abs, e.Name())) && !readOnly,
			Name:      e.Name(),
			Path:      s.wsRel(filepath.Join(abs, e.Name())),
			Dir:       e.IsDir(),
			Size:      info.Size(),
			MTime:     info.ModTime().UnixMilli(),
		})
	}
	// 目录在前，各自按名称排序。
	sort.Slice(out, func(i, j int) bool {
		if out[i].Dir != out[j].Dir {
			return out[i].Dir
		}
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})
	writeJSON(w, 200, map[string]any{"path": s.wsRel(abs), "entries": out, "readonly": parentReadOnly})
}

func workspacePrivatePath(path string) bool {
	for _, part := range strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '\\' }) {
		if strings.EqualFold(part, ".private") {
			return true
		}
	}
	return false
}

// GET /api/workspace/read?path=<rel> — inline text for view/edit. Binary or oversize
// files return {binary:true}/{too_large:true} with no content (use download instead).
func (s *Server) wsRead(w http.ResponseWriter, r *http.Request) {
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	abs, ok := s.wsResolve(r.URL.Query().Get("path"))
	if !ok {
		writeErr(w, 400, "非法路径")
		return
	}
	file, fi, err := workspaceOpen(root, abs)
	if err != nil {
		workspaceReadError(w, err)
		return
	}
	defer file.Close()
	if fi.IsDir() {
		writeErr(w, 400, "是目录，不能作为文件读取")
		return
	}
	if fi.Size() > maxWorkspaceRead {
		writeJSON(w, 200, map[string]any{"path": s.wsRel(abs), "size": fi.Size(), "too_large": true, "binary": true})
		return
	}
	data, err := io.ReadAll(io.LimitReader(file, maxWorkspaceRead+1))
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if len(data) > maxWorkspaceRead {
		writeJSON(w, 200, map[string]any{"too_large": true, "binary": true})
		return
	}
	if bytes.IndexByte(data, 0) >= 0 || !utf8.Valid(data) {
		writeJSON(w, 200, map[string]any{"path": s.wsRel(abs), "size": fi.Size(), "binary": true})
		return
	}
	writeJSON(w, 200, map[string]any{"path": s.wsRel(abs), "size": fi.Size(), "binary": false, "content": string(data), "readonly": workspaceReadOnly(root, abs)})
}

// POST /api/workspace/write  {path, content} — create/overwrite a text file.
func (s *Server) wsWrite(w http.ResponseWriter, r *http.Request) {
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	var req struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}
	if err := decode(w, r, &req); err != nil {
		writeBodyDecodeError(w, err, err.Error())
		return
	}
	abs, ok := s.wsResolve(req.Path)
	if !ok || abs == "." {
		writeErr(w, 400, "非法路径")
		return
	}
	parent, base, err := workspaceParent(root, abs, true)
	if err != nil {
		workspaceMutationError(w, err)
		return
	}
	defer parent.Close()
	if err := workspaceAtomicWrite(parent, base, strings.NewReader(req.Content)); err != nil {
		workspaceMutationError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "path": s.wsRel(abs)})
}

// POST /api/workspace/mkdir  {path}
func (s *Server) wsMkdir(w http.ResponseWriter, r *http.Request) {
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	var req struct {
		Path string `json:"path"`
	}
	if err := decode(w, r, &req); err != nil {
		writeBodyDecodeError(w, err, err.Error())
		return
	}
	abs, ok := s.wsResolve(req.Path)
	if !ok || abs == "." {
		writeErr(w, 400, "非法路径")
		return
	}
	parent, base, err := workspaceParent(root, abs, true)
	if err != nil {
		workspaceMutationError(w, err)
		return
	}
	defer parent.Close()
	if info, err := parent.Lstat(base); err != nil || !info.IsDir() {
		if err := parent.Mkdir(base, 0755); err != nil {
			workspaceMutationError(w, err)
			return
		}
	}
	writeJSON(w, 200, map[string]any{"ok": true, "path": s.wsRel(abs)})
}

// DELETE /api/workspace/delete?path=<rel> — removes a file or a directory tree
// (confined to the work dir; the root itself can't be deleted).
func (s *Server) wsDelete(w http.ResponseWriter, r *http.Request) {
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	abs, ok := s.wsResolve(r.URL.Query().Get("path"))
	if !ok {
		writeErr(w, 400, "非法路径")
		return
	}
	if abs == "." {
		writeErr(w, 400, "不能删除工作区根目录")
		return
	}
	if workspaceDeletionProtected(abs) {
		workspaceMutationError(w, errWorkspaceManaged)
		return
	}
	parent, base, err := workspaceParent(root, abs, false)
	if err != nil {
		workspaceMutationError(w, err)
		return
	}
	defer parent.Close()
	if _, err := parent.Lstat(base); err != nil {
		writeErr(w, 404, "路径不存在")
		return
	}
	if err := parent.RemoveAll(base); err != nil {
		workspaceMutationError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

// GET /api/workspace/download?path=<rel> — stream a file as an attachment.
func (s *Server) wsDownload(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Security-Policy", "sandbox")
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	abs, ok := s.wsResolve(r.URL.Query().Get("path"))
	if !ok {
		writeErr(w, 400, "非法路径")
		return
	}
	file, fi, err := workspaceOpen(root, abs)
	if err != nil {
		workspaceReadError(w, err)
		return
	}
	defer file.Close()
	if fi.IsDir() {
		writeErr(w, 404, "文件不存在")
		return
	}
	name := filepath.Base(abs)
	// RFC 5987 filename* keeps non-ASCII names intact; plain filename is the fallback.
	w.Header().Set("Content-Disposition", "attachment; filename=\""+sanitizeFilename(name)+"\"; filename*=UTF-8''"+url.PathEscape(name))
	http.ServeContent(w, r, name, fi.ModTime(), file)
}

// POST /api/workspace/upload?path=<dir> — multipart form field "file" (one or more).
func (s *Server) wsUpload(w http.ResponseWriter, r *http.Request) {
	root := s.wsRoot(w)
	if root == nil {
		return
	}
	defer root.Close()
	dirAbs, ok := s.wsResolve(r.URL.Query().Get("path"))
	if !ok {
		writeErr(w, 400, "非法路径")
		return
	}
	dir, info, err := workspaceOpen(root, dirAbs)
	if err != nil {
		workspaceReadError(w, err)
		return
	}
	dir.Close()
	if !info.IsDir() {
		writeErr(w, 400, "目标目录不存在")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxWorkspaceUpload)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		writeErr(w, 400, "解析上传失败或超出大小限制："+err.Error())
		return
	}
	defer r.MultipartForm.RemoveAll()
	files := r.MultipartForm.File["file"]
	if len(files) == 0 {
		writeErr(w, 400, "缺少上传文件(表单字段 file)")
		return
	}
	saved := 0
	for _, hdr := range files {
		name := filepath.Base(hdr.Filename) // strip any path component
		if name == "" || name == "." || name == ".." {
			continue
		}
		destAbs, okd := s.wsResolve(filepath.Join(s.wsRel(dirAbs), name))
		if !okd {
			continue
		}
		if err := saveUpload(root, hdr, destAbs); err != nil {
			workspaceMutationError(w, err)
			return
		}
		saved++
	}
	writeJSON(w, 200, map[string]any{"uploaded": saved})
}

func saveUpload(root *os.Root, hdr *multipart.FileHeader, dest string) error {
	src, err := hdr.Open()
	if err != nil {
		return err
	}
	defer src.Close()
	parent, base, err := workspaceParent(root, dest, false)
	if err != nil {
		return err
	}
	defer parent.Close()
	return workspaceAtomicWrite(parent, base, src)
}

func workspaceReadError(w http.ResponseWriter, err error) {
	if os.IsNotExist(err) {
		writeErr(w, http.StatusNotFound, "路径不存在")
		return
	}
	workspaceMutationError(w, err)
}

// sanitizeFilename strips characters unsafe for a Content-Disposition filename token.
func sanitizeFilename(name string) string {
	name = strings.ReplaceAll(name, "\"", "")
	name = strings.ReplaceAll(name, "\\", "")
	name = strings.ReplaceAll(name, "\n", "")
	name = strings.ReplaceAll(name, "\r", "")
	return name
}
