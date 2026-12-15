package apidocs

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/application"
	"github.com/goccy/go-yaml"
)

var pathParameterPattern = regexp.MustCompile(`\{[^}]+\}`)

func TestOpenAPICoversEveryPublicOperation(t *testing.T) {
	type operation struct {
		ID string `yaml:"operationId"`
	}
	type pathItem struct {
		Get     *operation `yaml:"get"`
		Post    *operation `yaml:"post"`
		Put     *operation `yaml:"put"`
		Delete  *operation `yaml:"delete"`
		Patch   *operation `yaml:"patch"`
		Options *operation `yaml:"options"`
		Head    *operation `yaml:"head"`
		Trace   *operation `yaml:"trace"`
	}
	var spec struct {
		Paths map[string]pathItem `yaml:"paths"`
	}
	if err := yaml.Unmarshal(OpenAPI, &spec); err != nil {
		t.Fatal(err)
	}
	covered := map[string]string{}
	operationIDs := map[string]string{}
	for path, item := range spec.Paths {
		methods := map[string]*operation{"GET": item.Get, "POST": item.Post, "PUT": item.Put, "DELETE": item.Delete,
			"PATCH": item.Patch, "OPTIONS": item.Options, "HEAD": item.Head, "TRACE": item.Trace}
		for method, declared := range methods {
			if declared == nil {
				continue
			}
			key := method + " " + normalizePath(path)
			if id := covered[key]; id != "" {
				t.Errorf("%s already declared with operationId %q", key, id)
			}
			id := strings.TrimSpace(declared.ID)
			if id == "" {
				t.Errorf("%s has no operationId", key)
				continue
			}
			if previous := operationIDs[id]; previous != "" {
				t.Errorf("duplicate operationId %q for %s and %s", id, previous, key)
			}
			operationIDs[id] = key
			covered[key] = id
		}
	}
	for _, op := range application.PublicOperations() {
		key := op.Method + " " + normalizePath(op.Path)
		if covered[key] == "" {
			t.Errorf("OpenAPI does not cover %s (%s)", op.Name, key)
		}
	}
	for _, key := range []string{
		"POST /api/runs/dispatch",
		"GET /api/runs/by-dispatch-key/{}",
		"POST /api/runs/dispatch/{}/seal",
		"POST /api/skills/{}/files",
		"GET /api/skills/{}/files/{}",
		"DELETE /api/skills/{}/files/{}",
		"POST /api/mcp-servers/{}/files",
		"GET /api/mcp-servers/{}/files/{}",
		"DELETE /api/mcp-servers/{}/files/{}",
		"GET /api/workflows/{}/agents",
		"POST /api/issues/{}/tasks/{}/recover-dispatch",
		"POST /api/issues/{}/tasks/{}/abandon-dispatch",
	} {
		if covered[key] == "" {
			t.Errorf("OpenAPI does not cover the execution SDK operation %s", key)
		}
	}
}

func TestOpenAPIIssueDispatchRecoveryContract(t *testing.T) {
	var spec struct {
		Paths map[string]struct {
			Post struct {
				OperationID string         `yaml:"operationId"`
				RequestBody map[string]any `yaml:"requestBody"`
				Responses   map[string]struct {
					Content map[string]struct {
						Schema struct {
							Ref string `yaml:"$ref"`
						} `yaml:"schema"`
					} `yaml:"content"`
				} `yaml:"responses"`
			} `yaml:"post"`
		} `yaml:"paths"`
	}
	if err := yaml.Unmarshal(OpenAPI, &spec); err != nil {
		t.Fatal(err)
	}
	op := spec.Paths["/api/issues/{issueId}/tasks/{taskId}/recover-dispatch"].Post
	if op.OperationID != "recoverIssueTaskDispatch" || op.RequestBody != nil {
		t.Fatal("dispatch recovery must declare the bodyless recoverIssueTaskDispatch operation")
	}
	if schema := op.Responses["200"].Content["application/json"].Schema.Ref; schema != "#/components/schemas/Task" {
		t.Errorf("dispatch recovery 200 schema = %q, want Task", schema)
	}
	for _, status := range []string{"200", "400", "401", "403", "404", "409", "501", "503"} {
		if _, ok := op.Responses[status]; !ok {
			t.Errorf("dispatch recovery missing status %s", status)
		}
	}
}

func TestOpenAPIIssueDispatchAbandonContract(t *testing.T) {
	type content map[string]struct {
		Schema struct {
			Ref        string   `yaml:"$ref"`
			Required   []string `yaml:"required"`
			Properties map[string]struct {
				Type    string `yaml:"type"`
				Minimum *int   `yaml:"minimum"`
			} `yaml:"properties"`
		} `yaml:"schema"`
	}
	var spec struct {
		Paths map[string]struct {
			Post struct {
				OperationID string `yaml:"operationId"`
				RequestBody struct {
					Required bool    `yaml:"required"`
					Content  content `yaml:"content"`
				} `yaml:"requestBody"`
				Responses map[string]struct {
					Content content `yaml:"content"`
				} `yaml:"responses"`
			} `yaml:"post"`
		} `yaml:"paths"`
	}
	if err := yaml.Unmarshal(OpenAPI, &spec); err != nil {
		t.Fatal(err)
	}
	op := spec.Paths["/api/issues/{issueId}/tasks/{taskId}/abandon-dispatch"].Post
	if op.OperationID != "abandonIssueTaskDispatch" || !op.RequestBody.Required {
		t.Fatal("dispatch abandonment must require a JSON command body")
	}
	request := op.RequestBody.Content["application/json"].Schema
	if !slices.Equal(request.Required, []string{"expectedGeneration", "reason"}) {
		t.Errorf("dispatch abandonment required fields = %v", request.Required)
	}
	generation := request.Properties["expectedGeneration"]
	if generation.Type != "integer" || generation.Minimum == nil || *generation.Minimum != 0 ||
		request.Properties["reason"].Type != "string" || request.Properties["legacyWritersDrained"].Type != "boolean" {
		t.Errorf("dispatch abandonment request properties = %+v", request.Properties)
	}
	if schema := op.Responses["200"].Content["application/json"].Schema.Ref; schema != "#/components/schemas/IssueDispatchAbandonReceipt" {
		t.Errorf("dispatch abandonment 200 schema = %q, want IssueDispatchAbandonReceipt", schema)
	}
	for _, status := range []string{"200", "400", "401", "403", "404", "409", "501", "503"} {
		if _, ok := op.Responses[status]; !ok {
			t.Errorf("dispatch abandonment missing status %s", status)
		}
	}
}

func TestOpenAPIExcludesInternalControlPlane(t *testing.T) {
	text := string(OpenAPI)
	for _, forbidden := range []string{"/signals:", "/api/otel/", "/leases", "sandbox-reclaim"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("OpenAPI contains internal control-plane marker %q", forbidden)
		}
	}
}

func normalizePath(path string) string {
	return pathParameterPattern.ReplaceAllString(path, "{}")
}
