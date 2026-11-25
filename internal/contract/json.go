package contract

import (
	"bytes"
	"encoding/json"
)

func decodeBytes(body []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return err
	}
	return EndJSON(dec)
}
