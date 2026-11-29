package server

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"

	"github.com/Alexander4731/Vestrail/db"
)

func (s *Server) findingDuplicateCandidates(w http.ResponseWriter, r *http.Request) {
	id, ok := s.findingTrafficAccess(w, r, false)
	if !ok {
		return
	}
	out, err := s.m.pg.FindingDuplicateCandidates(r.Context(), id)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) setFindingDuplicate(w http.ResponseWriter, r *http.Request) {
	id, ok := s.findingTrafficAccess(w, r, true)
	if !ok {
		return
	}
	var in struct {
		Target string `json:"duplicate_of"`
	}
	if !decodeCoverage(w, r, &in) {
		return
	}
	var target int64
	var err error
	if in.Target != "" {
		target, err = strconv.ParseInt(in.Target, 10, 64)
		if err != nil || target < 0 {
			writeErr(w, 400, "invalid duplicate target")
			return
		}
	}
	err = s.m.pg.SetFindingDuplicate(r.Context(), id, target)
	if err != nil {
		status := 500
		if errors.Is(err, db.ErrFindingDuplicate) {
			status = 400
		}
		if errors.Is(err, sql.ErrNoRows) {
			status = 404
		}
		if errors.Is(err, db.ErrTaskArchiveState) {
			status = 409
		}
		writeErr(w, status, err.Error())
		return
	}
	writeJSON(w, 200, map[string]bool{"saved": true})
}
func (s *Server) taskFindingCounts(w http.ResponseWriter, r *http.Request) {
	id, ok := s.coverageTaskID(w, r)
	if !ok {
		return
	}
	out, err := s.m.pg.TaskFindingCounts(r.Context(), id)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, out)
}
