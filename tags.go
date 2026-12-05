package horizon

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"go.laravel.com/model"
)

// Tagged is a job that gives the dashboard its tags, such as the IDs of the
// records it works on:
//
//	func (j RenderVideo) Tags() []string {
//		return []string{"render", fmt.Sprintf("video:%d", j.VideoID)}
//	}
//
// List the job in Config.Jobs for Horizon to call its Tags method. The job's
// queue:"model" fields hold only their model's key when Tags runs, as the
// queue stores them, and Horizon tags each of those models itself.
type Tagged interface {
	Tags() []string
}

// jobType is a job type of Config.Jobs.
type jobType struct {
	typ reflect.Type
	// models are the job's queue:"model" fields.
	models []modelField
}

// modelField is a job's queue:"model" field.
type modelField struct {
	index []int
	// json is the field's name in the job's data.
	json string
	// model is the model's type, and key the index of its key field.
	model reflect.Type
	key   []int
	shape reflect.Kind // Struct, Pointer, or Slice
}

// jobTypes reads the job types of jobs, by name.
func jobTypes(jobs []any) (map[string]*jobType, error) {
	types := map[string]*jobType{}
	for _, job := range jobs {
		if job == nil {
			return nil, fmt.Errorf("horizon: Config.Jobs holds nil")
		}
		t := reflect.TypeOf(job)
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		jt := &jobType{typ: t}
		if t.Kind() == reflect.Struct {
			for i := range t.NumField() {
				f := t.Field(i)
				tag, ok := f.Tag.Lookup("queue")
				if !ok || !f.IsExported() || !strings.HasPrefix(tag, "model") {
					continue
				}
				field := modelField{index: f.Index, json: jsonName(f), model: f.Type, shape: reflect.Struct}
				if k := f.Type.Kind(); k == reflect.Pointer || k == reflect.Slice {
					field.shape, field.model = k, f.Type.Elem()
				}
				key, err := model.KeyField(field.model)
				if err != nil {
					continue
				}
				field.key = key.Index
				jt.models = append(jt.models, field)
			}
		}
		types[jobName(job, t)] = jt
	}

	return types, nil
}

// jobName is the name the queue gives job, of type t: its JobName, or else
// its type with its package path.
func jobName(job any, t reflect.Type) string {
	if named, ok := job.(interface{ JobName() string }); ok {
		return named.JobName()
	}
	if t.PkgPath() == "" {
		return t.String()
	}

	return t.PkgPath() + "." + t.Name()
}

// jsonName is the name of f in JSON.
func jsonName(f reflect.StructField) string {
	name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
	if name == "" || name == "-" {
		return f.Name
	}

	return name
}

// tags returns the tags of the job named name with data: its Tags method's,
// one for each of its models, and Config.Tags's.
func (in *instance) tags(ctx context.Context, name string, data jsontext.Value) []string {
	var tags []string
	if jt, ok := in.jobs[name]; ok {
		tags = append(tags, jt.tags(data)...)
	}
	if in.cfg.Tags != nil {
		tags = append(tags, in.cfg.Tags(name, data)...)
	}

	return tags
}

// tags returns the tags of a job of type jt with data.
func (jt *jobType) tags(data jsontext.Value) []string {
	var fields map[string]jsontext.Value
	if json.Unmarshal(data, &fields) != nil {
		fields = nil
	}

	var tags []string
	keys := map[string][]jsontext.Value{}
	for _, f := range jt.models {
		raw, ok := fields[f.json]
		if !ok {
			continue
		}
		delete(fields, f.json)
		var values []jsontext.Value
		if f.shape == reflect.Slice {
			_ = json.Unmarshal(raw, &values)
		} else if string(raw) != "null" {
			values = []jsontext.Value{raw}
		}
		keys[f.json] = values
		for _, v := range values {
			tags = append(tags, modelName(f.model)+":"+keyString(v))
		}
	}

	if reflect.PointerTo(jt.typ).Implements(reflect.TypeFor[Tagged]()) || jt.typ.Implements(reflect.TypeFor[Tagged]()) {
		job := reflect.New(jt.typ)
		if rest, err := json.Marshal(fields); err == nil && fields != nil {
			_ = json.Unmarshal(rest, job.Interface())
		}
		for _, f := range jt.models {
			f.fill(job.Elem().FieldByIndex(f.index), keys[f.json])
		}
		tagged, ok := job.Interface().(Tagged)
		if !ok {
			tagged, _ = job.Elem().Interface().(Tagged)
		}
		if tagged != nil {
			tags = append(tags, tagged.Tags()...)
		}
	}

	return tags
}

// fill sets field, a job's model field, to models with keys.
func (f modelField) fill(field reflect.Value, keys []jsontext.Value) {
	one := func(raw jsontext.Value) reflect.Value {
		m := reflect.New(f.model).Elem()
		key := m.FieldByIndex(f.key)
		_ = json.Unmarshal(raw, key.Addr().Interface())

		return m
	}
	switch {
	case len(keys) == 0:
	case f.shape == reflect.Slice:
		models := reflect.MakeSlice(field.Type(), 0, len(keys))
		for _, k := range keys {
			models = reflect.Append(models, one(k))
		}
		field.Set(models)
	case f.shape == reflect.Pointer:
		m := reflect.New(f.model)
		m.Elem().Set(one(keys[0]))
		field.Set(m)
	default:
		field.Set(one(keys[0]))
	}
}

// modelName is a model type as a tag names it, such as models.User.
func modelName(t reflect.Type) string {
	return t.String()
}

// keyString is a key's JSON as a tag shows it: a string without its
// quotes.
func keyString(raw jsontext.Value) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}

	return string(raw)
}

// unique returns tags without empty and repeated tags, in order.
func unique(tags []string) []string {
	out := make([]string, 0, len(tags))
	for _, tag := range tags {
		if tag != "" && !slices.Contains(out, tag) {
			out = append(out, tag)
		}
	}

	return out
}
