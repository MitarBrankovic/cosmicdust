package indexer

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/c12s/cosmicdust/internal/store"
)

func nested(depth int) string {
	return strings.Repeat(`{"a":`, depth) + "1" + strings.Repeat("}", depth)
}

// A line that is one JSON object Elasticsearch takes is also its fields;
// anything else is a message only.
func TestJSONFields(t *testing.T) {
	for line, want := range map[string]string{
		`{"level":"error","msg":"disk full","n":3}`: `{"level":"error","msg":"disk full","n":3}`,
		"  {\"a\":1}\t": `{"a":1}`,
		`{"a":{"b":[1,{"c":2},[3,{"c":4}]]},"d":null}`: `{"a":{"b":[1,{"c":2},[3,{"c":4}]]},"d":null}`,
		`{"x":{"k":1},"y":{"k":2}}`:                    `{"x":{"k":1},"y":{"k":2}}`, // one key in two objects
		`{"k":[{"k":1},{"k":2}]}`:                      `{"k":[{"k":1},{"k":2}]}`,
		`{}`:                                           `{}`,
		nested(jsonMaxDepth):                           nested(jsonMaxDepth),
		`{"a":1,"a":2}`:                                "", // Elasticsearch refuses a key twice
		`{"a":{"b":1,"b":1}}`:                          "",
		nested(jsonMaxDepth + 1):                       "", // deeper than the field allows
		`{"a":1} {"b":2}`:                              "", // two objects
		`{"a":}`:                                       "",
		`{"a":1`:                                       "",
		`[{"a":1}]`:                                    "",
		`"text"`:                                       "",
		`GET /item/42 200`:                             "",
		`{` + strings.Repeat(`"k":"v",`, 0) + `"x":"` + strings.Repeat("y", jsonMaxBytes) + `"}`: "", // too long
	} {
		if got := string(jsonFields(line)); got != want {
			t.Errorf("%.60q: %.60q, want %.60q", line, got, want)
		}
	}
}

// The document of a JSON line carries both the line and its fields; that of
// any other line has no fields at all.
func TestLogDocFields(t *testing.T) {
	b, err := json.Marshal(logDocOf(&store.LogRow{Line: `{"level":"warn","req":{"path":"/a"}}`}))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	fields, _ := doc["fields"].(map[string]any)
	req, _ := fields["req"].(map[string]any)
	if doc["message"] != `{"level":"warn","req":{"path":"/a"}}` || fields["level"] != "warn" || req["path"] != "/a" {
		t.Fatalf("%s", b)
	}
	b, _ = json.Marshal(logDocOf(&store.LogRow{Line: "plain"}))
	if strings.Contains(string(b), `"fields"`) {
		t.Fatalf("%s", b)
	}
}

// A log stream made before the JSON fields gets them in its mapping when the
// indexer starts; an events stream, which has its own, does not.
func TestExistingStreamsGetTheFields(t *testing.T) {
	fx := newFixture(t)
	fx.es.docs["cosmicdust-logs-shop.api"] = map[string]json.RawMessage{}
	fx.es.docs["cosmicdust-events-shop.api"] = map[string]json.RawMessage{}
	if err := fx.x.round(context.Background()); err != nil {
		t.Fatal(err)
	}
	m := fx.es.mappings["cosmicdust-logs-shop.api"]
	if !strings.Contains(m, `"fields":{`) || !strings.Contains(m, `"flattened"`) {
		t.Fatalf("logs stream mapping %q", m)
	}
	if _, ok := fx.es.mappings["cosmicdust-events-shop.api"]; ok {
		t.Fatal("the events stream got the log fields")
	}
}
