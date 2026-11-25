package session

import (
	"net/http"

	"cachequorum/internal/contract"
	"cachequorum/internal/observe"
)

func (s *Service) window(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	after, err := contract.OptionalUint(q.Get("after"), 0, ^uint64(0))
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	through, err := contract.OptionalUint(q.Get("through"), 0, ^uint64(0))
	if err != nil || through != 0 && through < after {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	limit, err := contract.QueryInt(r, "limit", 500, 4096)
	if err != nil || limit == 0 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	filter := observe.WindowFilter{Prefix: q.Get("prefix"), Kind: q.Get("kind"), Source: q.Get("source")}
	for _, label := range []string{filter.Prefix, filter.Kind, filter.Source} {
		if label != "" && contract.Key(label) != nil {
			contract.ReplyError(w, contract.ErrInvalid)
			return
		}
	}
	contract.JSON(w, 200, s.events.Summarize(after, through, limit, filter))
}
