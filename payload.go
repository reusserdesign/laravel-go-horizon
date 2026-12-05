package horizon

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
)

// payload is a queued job's payload: the framework's, with the fields that
// Laravel's Horizon adds to the payloads it pushes (type, displayName,
// tags, silenced, pushedAt), and retry_of on a retry. The worker ignores
// the fields it doesn't know.
type payload struct {
	fields map[string]jsontext.Value
}

// parsePayload reads raw. It returns false for a payload that isn't a JSON
// object.
func parsePayload(raw []byte) (*payload, bool) {
	p := &payload{}
	if err := json.Unmarshal(raw, &p.fields); err != nil || p.fields == nil {
		return nil, false
	}

	return p, true
}

func (p *payload) string(key string) string {
	var s string
	_ = json.Unmarshal(p.fields[key], &s)

	return s
}

func (p *payload) set(key string, value any) {
	raw, err := json.Marshal(value)
	if err == nil {
		p.fields[key] = raw
	}
}

// id is the job's ID, which names its record in Horizon.
func (p *payload) id() string { return p.string("id") }

// name is the job's name, such as app/jobs.ProcessPodcast.
func (p *payload) name() string {
	if name := p.string("displayName"); name != "" {
		return name
	}

	return p.string("job")
}

func (p *payload) retryOf() string { return p.string("retry_of") }

func (p *payload) batch() string { return p.string("batch") }

func (p *payload) silenced() bool {
	var silenced bool
	_ = json.Unmarshal(p.fields["silenced"], &silenced)

	return silenced
}

func (p *payload) tags() []string {
	var tags []string
	_ = json.Unmarshal(p.fields["tags"], &tags)

	return tags
}

// encode returns the payload's JSON, its keys in order.
func (p *payload) encode() []byte {
	raw, err := json.Marshal(p.fields, json.Deterministic(true))
	if err != nil {
		return nil
	}

	return raw
}

// prepare adds Horizon's fields to the payload of a job being pushed, as
// Laravel's JobPayload::prepare does.
func (in *instance) prepare(ctx context.Context, p *payload) {
	name := p.string("job")
	tags := unique(append(p.tags(), in.tags(ctx, name, p.fields["data"])...))
	silenced := in.cfg.silenced[name]
	for _, tag := range tags {
		silenced = silenced || in.cfg.silencedTags[tag]
	}

	p.set("type", "job")
	p.set("displayName", name)
	p.set("tags", tags)
	p.set("silenced", silenced)
	p.set("pushedAt", microtimeString(ctx))
}
