package session

import (
	"net/http"

	"cachequorum/internal/contract"
	"cachequorum/internal/refresh"
)

func (s *Service) revalidate(w http.ResponseWriter, r *http.Request) {
	input := refresh.Cohort{Limit: 32, Budget: 8}
	if err := contract.Decode(w, r, 8192, &input); err != nil {
		contract.ReplyError(w, err)
		return
	}
	report, err := s.engine.Cohort(input)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	if report.Preview {
		contract.JSON(w, http.StatusOK, report)
		return
	}
	status := http.StatusAccepted
	if report.Changed {
		status = http.StatusConflict
	}
	contract.JSON(w, status, report)
}
