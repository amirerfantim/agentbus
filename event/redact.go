package event

import (
	"encoding/json"

	"github.com/staysup/agentbus/redact"
)

// Redacted is e with what looks like a credential hidden (redact.String) in
// every field that says why or how something ended: the errors, the reasons
// and the vendor's stop word. Those carry text copied from elsewhere -- a
// vendor's error body, which can quote the key it was sent; a Go error, which
// can quote a URL with a password; an agent's stderr. Clean calls it, and
// every sink that writes events calls Clean, so no path can skip it.
//
// The guess by shape is not run on the conversation: the person's words, the
// model's reply, tool input and output, the context a turn was given, a
// command's line and output, the shell turn's output, file diffs and a
// program's own data. A pattern there would change code and text the person
// works on. Every credential AgentBus handled is hidden there by its exact
// value, before this runs (RecordJSON).
func (e Event) Redacted() Event {
	e.Error = redact.String(e.Error)
	e.ErrorTail = redact.String(e.ErrorTail)
	e.StopReason = redact.String(e.StopReason)
	e.RecoveredReason = redact.String(e.RecoveredReason)
	if e.Changes != nil && e.Changes.Error != "" {
		c := *e.Changes
		c.Error = redact.String(c.Error)
		e.Changes = &c
	}
	if e.Applied != nil {
		a := *e.Applied
		a.Error = redact.String(a.Error)
		a.Conflicts = refusedRedacted(a.Conflicts)
		e.Applied = &a
	}
	if e.Removed != nil {
		r := *e.Removed
		r.Error = redact.String(r.Error)
		e.Removed = &r
	}
	if e.Failed != nil {
		f := *e.Failed
		f.Error = redact.String(f.Error)
		e.Failed = &f
	}
	if e.Updated != nil {
		u := *e.Updated
		u.Error = redact.String(u.Error)
		e.Updated = &u
	}
	if e.Previewed != nil && len(e.Previewed.Conflicts) > 0 {
		p := *e.Previewed
		p.Conflicts = refusedRedacted(p.Conflicts)
		e.Previewed = &p
	}
	if len(e.ToolsHidden) > 0 {
		h := make([]HiddenTool, len(e.ToolsHidden))
		for i, t := range e.ToolsHidden {
			t.Why = redact.String(t.Why)
			h[i] = t
		}
		e.ToolsHidden = h
	}
	return e
}

// refusedRedacted is files with each why redacted, in a new slice: the
// caller's stays as it was.
func refusedRedacted(files []RefusedFile) []RefusedFile {
	if len(files) == 0 {
		return files
	}
	out := make([]RefusedFile, len(files))
	for i, f := range files {
		f.Why = redact.String(f.Why)
		out[i] = f
	}
	return out
}

// RecordJSON is the rule an event's JSON is matched by for credentials
// AgentBus handled (redact.Known), wherever an event is written or sent:
// every string, but the values of AgentBus's own fields (OwnKeys), so a value
// remembered by mistake can never change a kind or an id; and keys only in a
// program's data and a tool's input, where any JSON goes. event/redact_test.go
// places every text field, so a new field must be placed.
var RecordJSON = &redact.JSONRule{Own: OwnKeys, Free: map[string]bool{"data": true, "tool_input": true}}

// OwnKeys are the JSON names of the fields whose values AgentBus makes
// itself: ids, references, hashes, checkpoints and its own fixed words.
var OwnKeys = map[string]bool{
	"access": true, "account": true, "action": true, "agent_home": true, "agent_id": true, "applied_to": true, "applied_turn": true,
	"approval": true, "archive_why": true, "change": true, "changed": true, "changeset": true, "checkpoint": true,
	"command_limit": true, "continuity": true, "diffs_why": true, "dropped_turns": true, "edited": true, "engine": true, "event": true,
	"exchange": true, "folded_turns": true, "folder_ref": true, "from": true, "head_turn": true,
	"hold": true, "id": true, "job_session": true, "job_workspace": true, "kept": true, "key_id": true, "kind": true, "level": true,
	"machine": true, "marked_by": true, "markers": true, "message": true, "model_source": true, "merged_checkpoint": true, "missing": true, "mode": true, "new_mode": true, "old_mode": true,
	"on": true, "outcome": true, "owner": true, "policy": true, "reason": true, "recovered_from": true, "replay_from": true, "reviews_turn": true, "reviews_workspace": true,
	"reply_to": true, "report": true, "request_hash": true, "reset_to": true, "result": true, "resume_id": true, "rules_version": true, "run": true,
	"runner": true, "integration_kind": true, "secret_source": true, "secret_version": true, "session": true, "sessions": true, "settings": true, "sha256": true,
	"sha256_before": true, "state": true, "subject": true, "theirs_checkpoint": true, "to": true,
	"turn": true, "turn_kind": true, "turns": true, "unkept": true, "unrecorded": true, "update": true, "watches": true, "workspace": true,
}

// Clean is e as it may be written anywhere an event is kept or shown: first
// each field that says why something ended has every credential this process
// handled and what looks like one hidden, matched together on the field as it
// is (Redacted, redact.String); then every credential this process handled is
// hidden in every other string but AgentBus's own fields (RecordJSON). Every
// sink that writes events calls it: the store and JSONLines.
func (e Event) Clean() (Event, error) {
	e, _, err := e.CleanJSON()
	return e, err
}

// CleanJSON is Clean that answers the cleaned event's JSON too, as
// json.Marshal writes it, so a caller that stores the event encodes it once
// (store.appendIn: an event of 16 MiB is otherwise encoded twice).
func (e Event) CleanJSON() (Event, []byte, error) {
	e = e.Redacted()
	data, err := json.Marshal(e)
	if err != nil {
		return e, nil, err
	}
	if hid, changed := redact.Known.HideJSON(data, RecordJSON); changed {
		var known Event
		if err := json.Unmarshal(hid, &known); err != nil {
			return e, nil, err
		}
		e = known
		if data, err = json.Marshal(e); err != nil {
			return e, nil, err
		}
	}
	return e, data, nil
}
