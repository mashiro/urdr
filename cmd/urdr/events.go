package main

import (
	"bytes"
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// eventText returns an event's union as the service wrote it in JSON, or
// its type and size when the service could not.
func eventText(e *urdrv1.AdminEvent) string {
	if e.GetJson() != "" {
		return compact([]byte(e.GetJson()))
	}
	a := e.GetEvent().GetEvent()
	return fmt.Sprintf("%s (%d bytes)", a.GetTypeUrl(), len(a.GetValue()))
}

// compact returns JSON without the spaces protojson adds at random.
func compact(b []byte) string {
	var out bytes.Buffer
	if err := json.Compact(&out, b); err != nil {
		return string(b)
	}
	return out.String()
}

// eventJSON returns an event as JSON: as AdminService returns it, with
// every field, and its union decoded in place of the Any (which only the
// application's types decode) when the service wrote it.
func eventJSON(e *urdrv1.AdminEvent) (map[string]any, error) {
	e = proto.CloneOf(e)
	a := e.GetEvent().GetEvent()
	if e.HasEvent() {
		e.GetEvent().ClearEvent()
	}
	b, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(e)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	var union any = map[string]any{"@type": a.GetTypeUrl()}
	if e.GetJson() != "" {
		union = json.RawMessage(e.GetJson())
	}
	if ev, ok := m["event"].(map[string]any); ok {
		ev["event"] = union
	}
	delete(m, "json")
	return m, nil
}

// printEvents prints the events as JSON under the key, one event alone
// when single is set.
func (c *cli) printEvents(key string, events []*urdrv1.AdminEvent, single bool) error {
	out := make([]any, len(events))
	for i, e := range events {
		m, err := eventJSON(e)
		if err != nil {
			return fmt.Errorf("printing the events as JSON: %w", err)
		}
		out[i] = m
	}
	var v any = out
	if single {
		v = out[0]
	}
	b, err := json.MarshalIndent(map[string]any{key: v}, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(c.stdout, "%s\n", b)
	return err
}
