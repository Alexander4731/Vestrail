package server

import (
	"context"
	"sync"
)

// ioSequence gives one operation ownership without holding a state mutex while
// it waits or performs I/O. State snapshots and unrelated tasks remain available.
// Operations must not recursively enter the same sequence.
type ioSequence struct {
	once sync.Once
	turn chan struct{}
}

// begin is for existing lifecycle operations whose commit must finish even
// when their original caller is gone. Request-scoped writes use enter instead.
func (s *ioSequence) begin() func() {
	finish, _ := s.enter(context.Background())
	return finish
}

func (s *ioSequence) enter(ctx context.Context) (func(), error) {
	s.once.Do(func() {
		s.turn = make(chan struct{}, 1)
		s.turn <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.turn:
		if err := ctx.Err(); err != nil {
			s.turn <- struct{}{}
			return nil, err
		}
		return func() { s.turn <- struct{}{} }, nil
	}
}
