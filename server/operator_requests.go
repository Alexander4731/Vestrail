package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
)

func (s *Server) listOperatorRequests(w http.ResponseWriter, r *http.Request) {
	t := s.m.ResolveTask(r.PathValue("id"))
	if t == nil {
		writeErr(w, 404, "task not found")
		return
	}
	id, _ := strconv.ParseInt(t.ID, 10, 64)
	items, err := s.m.pg.ListOperatorRequests(r.Context(), id)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"items": items})
}

func (s *Server) resolveOperatorRequest(w http.ResponseWriter, r *http.Request) {
	t := s.m.ResolveTask(r.PathValue("id"))
	if t == nil {
		writeErr(w, 404, "task not found")
		return
	}
	if s.engine.IsDeleting(t.ID) {
		writeErr(w, 409, "任务正在删除")
		return
	}
	id, ok := pathInt(r, "reqID")
	if !ok {
		writeErr(w, 400, "bad request id")
		return
	}
	var in struct {
		Values  map[string]string `json:"values"`
		Dismiss bool              `json:"dismiss"`
	}
	if err := decode(w, r, &in); err != nil {
		writeBodyDecodeError(w, err, "输入无效")
		return
	}
	taskID, _ := strconv.ParseInt(t.ID, 10, 64)
	// Creation owns this sequence until pause/Worker handoff has completed.
	// Waiting uses no state mutex, including while activity persistence is slow.
	finish, err := t.operatorIO.enter(r.Context())
	if err != nil {
		writeErr(w, 408, "求助处理已取消")
		return
	}
	defer finish()
	if !s.engine.beginTaskOperation(t.ID) {
		writeErr(w, 409, "任务正在删除")
		return
	}
	defer s.engine.decInflight(t.ID)
	// Wait for accepted blocking requests to finish their current tool and commit
	// paused state. Resolve never races a late worker settlement back into paused.
	deadline := time.Now().Add(workControlWaitTimeout)
	for {
		active, err := s.m.pg.OperatorRequestRunning(r.Context(), taskID, id)
		if err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		if !active {
			break
		}
		if time.Now().After(deadline) {
			writeErr(w, 409, "Worker 正在收尾，请稍后重试")
			return
		}
		if sleepCtx(r.Context(), 50*time.Millisecond) {
			return
		}
	}
	item, err := s.m.pg.ResolveOperatorRequest(r.Context(), taskID, id, in.Values, in.Dismiss)
	if err != nil {
		status := 400
		if errors.Is(err, db.ErrOperatorRequestConflict) {
			status = 409
		}
		writeErr(w, status, err.Error())
		return
	}
	response := map[string]any{"request": item}
	if item.Severity == "blocking_task" {
		remaining, err := s.m.pg.HasBlockingOperatorRequests(r.Context(), taskID)
		if err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		if !remaining && t.lifecycleSnapshot().PauseReason == "等待操作员处理任务级求助" {
			queued, err := s.admitTask(t, "resume")
			if err != nil {
				// The response is already committed. Do not invite duplicate input
				// or claim that execution resumed when admission failed.
				response["resume_warning"] = "输入已保存，但任务恢复失败，请检查任务状态后点击继续：" + err.Error()
			} else {
				response["queued"] = queued
			}
		}
	}
	t.Notify()
	writeJSON(w, 200, response)
}

func (e *Engine) operatorRequester(t *Task, intentID int64) agent.OperatorRequester {
	return func(ctx context.Context, request db.OperatorRequest) (*db.OperatorRequest, error) {
		finish, err := t.operatorIO.enter(ctx)
		if err != nil {
			return nil, err
		}
		defer finish()
		if !e.beginTaskOperation(t.ID) {
			return nil, errors.New("任务正在删除")
		}
		defer e.decInflight(t.ID)
		if intentID > 0 {
			request.IntentID = &intentID
		}
		taskID, _ := strconv.ParseInt(t.ID, 10, 64)
		item, created, err := e.m.pg.CreateOperatorRequest(ctx, taskID, request)
		if err != nil {
			return nil, err
		}
		if intentID > 0 && request.Severity == "blocking_intent" {
			e.workMu.Lock()
			if run := e.work[intentID]; run != nil && !run.settling {
				run.waitingOperator = true
			}
			e.workMu.Unlock()
		}
		if created {
			e.emitActivity(t, db.Activity{Worker: "system", Kind: "status", Summary: fmt.Sprintf("需要操作员输入 #%d：%s", item.ID, item.Title)})
		}
		if request.Severity == "blocking_task" {
			e.pauseForInput(t, "等待操作员处理任务级求助")
		}
		return item, nil
	}
}

func (s *Server) steerIntent(w http.ResponseWriter, r *http.Request) {
	t := s.m.ResolveTask(r.PathValue("id"))
	if t == nil {
		writeErr(w, 404, "task not found")
		return
	}
	id, ok := pathInt(r, "iid")
	if !ok {
		writeErr(w, 400, "bad intent id")
		return
	}
	n, err := t.Store.GetNode(id)
	if err != nil || n == nil || n.Kind != db.KindIntent {
		writeErr(w, 404, "intent not found")
		return
	}
	var in struct {
		Message string `json:"message"`
	}
	if err := decode(w, r, &in); err != nil {
		writeBodyDecodeError(w, err, "消息无效")
		return
	}
	if len([]rune(in.Message)) > 4000 {
		writeErr(w, 400, "消息不能超过 4000 字符")
		return
	}
	message, ok := s.prepareChatMentionMessage(w, in.Message)
	if !ok {
		return
	}
	input, err := s.engine.admitWorkSteer(id, message)
	if err != nil {
		writeErr(w, 409, err.Error())
		return
	}
	a := userActivityWithAttachments("operator", in.Message, nil)
	a.NodeID = &id
	markInterjection(&a, in.Message, nil)
	saved := s.engine.emitActivity(t, a)
	if saved.ID == 0 {
		input.err = errors.New("插话保存失败")
	}
	close(input.ready)
	if input.err != nil {
		writeErr(w, 500, input.err.Error())
		return
	}
	writeJSON(w, 202, map[string]any{"mode": "steered"})
}
