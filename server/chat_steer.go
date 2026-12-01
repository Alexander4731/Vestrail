package server

import (
	"context"
	"errors"
	"strings"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
)

const maxChatSteers = 16

// ready closes only after persistence. Hooks never deliver an unrecorded message.
type chatInput struct {
	message string
	ready   chan struct{}
	err     error
	queued  int
}

// All fields are protected by Server.chatMu. No I/O runs under that lock.
type activeTurn struct {
	seg         int
	ctx         context.Context
	cancel      context.CancelCauseFunc
	steerQ      []*chatInput
	nextQ       []*chatInput
	closing     bool
	done        chan struct{}
	result      error
	userMessage bool
}

func (s *Server) admitChat(key string, seg int, message string) (*activeTurn, *chatInput, bool, error) {
	s.chatMu.Lock()
	defer s.chatMu.Unlock()
	if s.chatTurns == nil {
		s.chatTurns = make(map[string]*activeTurn)
	}
	if s.chatBusy == nil {
		s.chatBusy = make(map[string]bool)
	}
	if s.chatCancel == nil {
		s.chatCancel = make(map[string]context.CancelCauseFunc)
	}
	turn := s.chatTurns[key]
	fresh := turn == nil
	if fresh {
		base := s.ctx
		if base == nil {
			base = context.Background()
		}
		ctx, cancel := context.WithCancelCause(base)
		turn = &activeTurn{seg: seg, ctx: ctx, cancel: cancel, done: make(chan struct{})}
		s.chatTurns[key] = turn
		s.chatBusy[key] = true
		s.chatCancel[key] = cancel
	} else if turn.seg != seg {
		return nil, nil, false, errors.New("另一分段正在运行，请在该分段插话或等待其结束")
	}
	if len(turn.steerQ)+len(turn.nextQ) >= maxChatSteers {
		return nil, nil, false, errors.New("插话队列已满，请稍候重试")
	}
	in := &chatInput{message: message, ready: make(chan struct{})}
	if turn.closing {
		turn.nextQ = append(turn.nextQ, in)
	} else {
		turn.steerQ = append(turn.steerQ, in)
	}
	in.queued = len(turn.steerQ) + len(turn.nextQ)
	return turn, in, fresh, nil
}

func (s *Server) drainChat(turn *activeTurn, closeIfEmpty bool) string {
	s.chatMu.Lock()
	inputs := turn.steerQ
	turn.steerQ = nil
	if len(inputs) == 0 && closeIfEmpty {
		turn.closing = true
	}
	s.chatMu.Unlock()
	var messages []string
	for _, in := range inputs {
		<-in.ready
		if in.err == nil {
			messages = append(messages, in.message)
		}
	}
	return strings.Join(messages, "\n\n")
}

// runChatTurns transfers accepted messages to a new turn after the closing
// barrier (including SDK budget/error exits which do not call Stop).
func (s *Server) runChatTurns(key string, turn *activeTurn, run func(context.Context, string) error) (err error) {
	defer func() {
		turn.result = err
		close(turn.done)
		turn.cancel(agent.AbortChatTurnFinished)
		s.chatMu.Lock()
		if s.chatTurns[key] == turn {
			delete(s.chatTurns, key)
			delete(s.chatBusy, key)
			delete(s.chatCancel, key)
		}
		s.chatMu.Unlock()
	}()
	for {
		message := s.drainChat(turn, false)
		if message != "" {
			ctx := agent.WithChatHooks(turn.ctx, func(inner harness.HookRunner) harness.HookRunner {
				return chatSteerHooks{inner: inner, drain: func(closing bool) string { return s.drainChat(turn, closing) }}
			})
			if turn.userMessage {
				ctx = intercept.WithReviewContext(ctx, "", intercept.ReviewBackground{Source: intercept.BackgroundUserMessage, Text: message})
			}
			err = run(ctx, message)
		}
		s.chatMu.Lock()
		if len(turn.steerQ)+len(turn.nextQ) == 0 || (s.ctx != nil && s.ctx.Err() != nil) {
			delete(s.chatTurns, key)
			delete(s.chatBusy, key)
			delete(s.chatCancel, key)
			s.chatMu.Unlock()
			return err
		}
		turn.cancel(agent.AbortChatTurnFinished)
		base := s.ctx
		if base == nil {
			base = context.Background()
		}
		ctx, cancel := context.WithCancelCause(base)
		turn.ctx, turn.cancel, turn.closing = ctx, cancel, false
		turn.steerQ = append(turn.steerQ, turn.nextQ...)
		turn.nextQ = nil
		s.chatCancel[key] = cancel
		s.chatMu.Unlock()
	}
}

type chatSteerHooks struct {
	inner harness.HookRunner
	drain func(bool) string
}

func (h chatSteerHooks) PreToolUse(ctx context.Context, name string, input []byte) (bool, string, []byte) {
	if message := h.drain(false); message != "" {
		return true, "【用户实时插话引导】\n" + message + "\n本次工具尚未执行，请据此调整下一步。", nil
	}
	if h.inner != nil {
		return h.inner.PreToolUse(ctx, name, input)
	}
	return false, "", nil
}
func (h chatSteerHooks) PostToolUse(ctx context.Context, name string, input, result []byte, isErr bool) {
	if h.inner != nil {
		h.inner.PostToolUse(ctx, name, input, result, isErr)
	}
}
func (h chatSteerHooks) Stop(ctx context.Context, messages []llm.Message) (bool, []string, string) {
	if message := h.drain(true); message != "" {
		return false, []string{"【用户实时插话引导】\n" + message}, ""
	}
	if h.inner != nil {
		return h.inner.Stop(ctx, messages)
	}
	return false, nil, ""
}
