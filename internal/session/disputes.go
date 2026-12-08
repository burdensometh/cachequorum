package session

import (
	"net/http"

	"cachequorum/internal/contract"
)

// disputes reports every key whose generation is currently quarantined because
// mirrors returned contradictory bytes for the same generation.
func (s *Service) disputes(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, http.StatusOK, map[string]any{"disputes": s.engine.Disputes()})
}
