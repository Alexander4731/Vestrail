package server

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Alexander4731/Vestrail/db"
)

var operatorNoteRequestID = regexp.MustCompile(`^[A-Za-z0-9_-]{16,100}$`)

func (s *Server) saveOperatorNote(w http.ResponseWriter, r *http.Request) {
	t := s.m.ResolveTask(r.URL.Query().Get("task"))
	if t == nil {
		writeErr(w, 404, "任务不存在")
		return
	}
	var req struct {
		Segment   int    `json:"seg"`
		RequestID string `json:"request_id"`
		Text      string `json:"text"`
	}
	if err := decodeLimited(w, r, &req, 32<<10, false); err != nil {
		writeBodyDecodeError(w, err, "无效的留言")
		return
	}
	req.Text = strings.TrimSpace(req.Text)
	if !operatorNoteRequestID.MatchString(req.RequestID) || req.Segment < 0 || req.Text == "" || utf8.RuneCountInString(req.Text) > 4000 {
		writeErr(w, 400, "请输入 1–4000 字的留言并指定有效会话")
		return
	}
	if !s.engine.beginTaskOperation(t.ID) {
		writeErr(w, 409, "任务正在归档或删除")
		return
	}
	defer s.engine.decInflight(t.ID)
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	finish, err := t.activityIO.enter(ctx)
	if err != nil {
		writeErr(w, 503, errDataSourceUnavailable)
		return
	}
	defer finish()
	note, created, err := t.Store.SaveOperatorNote(ctx, req.Segment, req.RequestID, req.Text)
	if err != nil {
		if errors.Is(err, db.ErrOperatorNoteSession) || errors.Is(err, db.ErrOperatorNoteConflict) {
			writeErr(w, 409, err.Error())
		} else {
			writeErr(w, 503, errDataSourceUnavailable)
		}
		return
	}
	if created {
		s.engine.Broadcaster().Publish(t.ID, note)
	}
	writeJSON(w, 200, activityDTO(note))
}
