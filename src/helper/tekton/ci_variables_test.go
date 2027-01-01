// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tekton

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/berrybytes/01cloud-tekton-ci/model"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	"github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	testNamespace = "app-ci"
	testSecret    = "secret-app-ci"
	templateDir   = "../../../data.sample/v1"
)

// tektonServer is a small Tekton API: it stores what the controller creates.
type tektonServer struct {
	sync.Mutex
	objects map[string]map[string]interface{} // "tasks/build-push-docker-image"
}

func (s *tektonServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.Lock()
	defer s.Unlock()
	w.Header().Set("Content-Type", "application/json")
	key, ok := strings.CutPrefix(r.URL.Path, "/apis/tekton.dev/v1/namespaces/"+testNamespace+"/")
	if !ok {
		http.Error(w, "unexpected path "+r.URL.Path, http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		if s.objects[key] == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonNotFound, Code: http.StatusNotFound})
			return
		}
	case http.MethodPost, http.MethodPut:
		object := map[string]interface{}{}
		if err := json.NewDecoder(r.Body).Decode(&object); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		metadata := object["metadata"].(map[string]interface{})
		if metadata["name"] == nil {
			metadata["name"] = fmt.Sprint(metadata["generateName"], "1")
		}
		if r.Method == http.MethodPost {
			key += "/" + metadata["name"].(string)
		}
		if (s.objects[key] != nil) != (r.Method == http.MethodPut) {
			http.Error(w, r.Method+" on wrong state of "+key, http.StatusConflict)
			return
		}
		s.objects[key] = object
	default:
		http.Error(w, "unexpected method "+r.Method, http.StatusMethodNotAllowed)
		return
	}
	_ = json.NewEncoder(w).Encode(s.objects[key])
}

func (s *tektonServer) task(t *testing.T, name string) *v1.Task {
	t.Helper()
	s.Lock()
	defer s.Unlock()
	object := s.objects["tasks/"+name]
	if object == nil {
		t.Fatalf("task %s was not created", name)
	}
	task := &v1.Task{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object, task); err != nil {
		t.Fatal(err)
	}
	return task
}

func newTestController(t *testing.T, input smodel.CIRequest) (*TektonCrd, *tektonServer) {
	t.Helper()
	t.Setenv("TEKTON_FILE_PATH", templateDir)
	tekton := &tektonServer{objects: map[string]map[string]interface{}{}}
	server := httptest.NewServer(tekton)
	t.Cleanup(server.Close)
	client, err := versioned.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	input.Namespace = testNamespace
	input.GitUrl = "https://example.com/app.git"
	input.BuildScript = "RlJPTSBzY3JhdGNo"
	input.RepositoryImage.Name = "example.com/app"
	input.RepositoryImage.Tag = "1"
	return &TektonCrd{model.Pipeline{Input: &input, ClientSet: fake.NewSimpleClientset(), TektonClient: client}}, tekton
}

func plain(name, value string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, Value: value}
}

func fromSecret(name string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		Key:                  name,
		LocalObjectReference: corev1.LocalObjectReference{Name: testSecret},
	}}}
}

func buildPushEnv(ciVariables ...corev1.EnvVar) []corev1.EnvVar {
	return append([]corev1.EnvVar{
		plain("DOCKER_USER", "$(params.docker_user)"),
		plain("DOCKER_TOKEN", "$(params.docker_token)"),
		plain("DOCKER_SERVICE", "$(params.docker_service)"),
		plain("DOCKER_FILE", "$(params.dockerfile)"),
		plain("DOCKER_IGNORE", "$(params.dockerignore)"),
		plain("DOCKER_URL", "$(params.destination)"),
		plain("BASE_IMAGE", "$(params.base_image)"),
		plain("BASE_TAG", "$(params.base_tag)"),
	}, ciVariables...)
}

func checkEnv(t *testing.T, task *v1.Task, want []corev1.EnvVar) {
	t.Helper()
	if len(task.Spec.Steps) == 0 {
		t.Errorf("task %s has no steps", task.Name)
	}
	for _, step := range task.Spec.Steps {
		if !reflect.DeepEqual(step.Env, want) {
			t.Errorf("task %s, step %s env:\n got %+v\nwant %+v", task.Name, step.Name, step.Env, want)
		}
	}
}

// DOCKER_URL clashes with the build task on purpose: the task's value must win.
const testRunScript = `{"VITE_API":"https://api.example.com","NPM_LEVEL":"warn","my.var":"x","DOCKER_URL":"example.com/other:tag"}`

func TestDefaultPipelineEnv(t *testing.T) {
	steps := []map[string]string{{"Name": "Test", "Command": "npm test"}, {"Name": "lint", "Command": "npm run lint"}}
	ciEnv := []corev1.EnvVar{fromSecret("NPM_LEVEL"), fromSecret("VITE_API"), fromSecret("my.var"), plain(ciVariableNamesEnv, "NPM_LEVEL VITE_API")}
	stepEnv := append([]corev1.EnvVar{fromSecret("DOCKER_URL")}, ciEnv...)
	stepEnv[len(stepEnv)-1] = plain(ciVariableNamesEnv, "DOCKER_URL NPM_LEVEL VITE_API")

	for _, tt := range []struct {
		name, runScript  string
		build, extraStep []corev1.EnvVar
	}{
		{name: "no CI variables", build: buildPushEnv()},
		{name: "empty CI variables", runScript: "{}", build: buildPushEnv()},
		{name: "CI variables", runScript: testRunScript, build: buildPushEnv(ciEnv...), extraStep: stepEnv},
	} {
		t.Run(tt.name, func(t *testing.T) {
			controller, tekton := newTestController(t, smodel.CIRequest{RunScript: tt.runScript, CISteps: steps})
			// The second run updates the tasks instead of creating them.
			for run := range 2 {
				delete(tekton.objects, "pipelineruns/zro-pipeline-run1")
				if _, err := controller.CreateCIPipeline(t.Context()); err != nil {
					t.Fatalf("run %d: %v", run, err)
				}
				checkEnv(t, tekton.task(t, "build-push-docker-image"), tt.build)
				checkEnv(t, tekton.task(t, "test"), tt.extraStep)
				checkEnv(t, tekton.task(t, "lint"), tt.extraStep)
			}
		})
	}
}

func readTemplate(t *testing.T, name string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(templateDir, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func customFiles(files map[string]interface{}) *map[string]interface{} {
	return &map[string]interface{}{"ci_files": files}
}

func TestCustomPipelineEnv(t *testing.T) {
	controller, tekton := newTestController(t, smodel.CIRequest{
		RunScript: testRunScript,
		CiFiles: customFiles(map[string]interface{}{
			"build.yaml":    readTemplate(t, "task-build-push.yaml"),
			"clone.yaml":    readTemplate(t, "task-clone.yaml"),
			"pipeline.yaml": "---\n# main\n---\n" + readTemplate(t, "pipeline.yaml") + "\n--- # run\r\n" + strings.Replace(readTemplate(t, "pipelinerun.yaml"), "generateName:", "name:", 1),
		}),
	})
	if _, err := controller.CreateCIPipeline(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkEnv(t, tekton.task(t, "build-push-docker-image"), buildPushEnv(
		fromSecret("NPM_LEVEL"), fromSecret("VITE_API"), fromSecret("my.var"), plain(ciVariableNamesEnv, "NPM_LEVEL VITE_API")))
	if _, err := controller.ClientSet.CoreV1().Secrets(testNamespace).Get(t.Context(), testSecret, metav1.GetOptions{}); err != nil {
		t.Errorf("CI variables were not saved: %v", err)
	}
}

func TestUnreadableCIVariablesStopPipeline(t *testing.T) {
	controller, tekton := newTestController(t, smodel.CIRequest{RunScript: testRunScript})
	client := fake.NewSimpleClientset()
	client.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("server unavailable")
	})
	controller.ClientSet = client
	_, err := controller.CreateCIPipeline(t.Context())
	if err == nil || !strings.Contains(err.Error(), testNamespace+"/"+testSecret) {
		t.Errorf("got error %v, want one naming the secret", err)
	}
	if strings.Contains(fmt.Sprint(err), "api.example.com") {
		t.Errorf("error shows a value: %v", err)
	}
	if tekton.objects["pipelineruns/zro-pipeline-run1"] != nil {
		t.Error("pipeline ran without its CI variables")
	}
}

func TestCISecretValues(t *testing.T) {
	controller, _ := newTestController(t, smodel.CIRequest{
		RunScript: `{"TEXT":"a=\"b\" <c>","INT":30000000,"BIG":12345678901234567890,"FLOAT":1.50,"BOOL":false,"NULL":null,"LIST":[1,"<a>"],"OBJECT":{"url":"https://x?a=1&b=2"}}`,
	})
	if err := controller.CreateCISecret(t.Context()); err != nil {
		t.Fatal(err)
	}
	secret, err := controller.ClientSet.CoreV1().Secrets(testNamespace).Get(t.Context(), testSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"TEXT": `a="b" <c>`, "INT": "30000000", "BIG": "12345678901234567890", "FLOAT": "1.50", "BOOL": "false",
		"NULL": "", "LIST": `[1,"<a>"]`, "OBJECT": `{"url":"https://x?a=1&b=2"}`,
	} {
		if got := string(secret.Data[name]); got != want {
			t.Errorf("%s: got %q, want %q", name, got, want)
		}
	}
}

func TestSplitManifests(t *testing.T) {
	for _, tt := range []struct {
		name, contents string
		want           int
	}{
		{"empty", "", 0},
		{"only comments", "# a\n---\n\n# b\n", 0},
		{"separator then comment", "---\n# a\n---\na: 1\n", 1},
		{"only separators", "---\n---\n", 0},
		{"leading separator", "---\na: 1\n", 1},
		{"commented and CRLF separators", "a: 1\r\n---\r\nb: 1\r\n--- # c\r\nc: 1\r\n", 3},
		{"dashes inside a document", "key: |\n  -----BEGIN CERTIFICATE-----\n  abc\n  -----END CERTIFICATE-----\ntext: a --- b\n", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := splitManifests(tt.contents)
			if err != nil || len(got) != tt.want {
				t.Errorf("got %d documents, error %v, want %d: %q", len(got), err, tt.want, got)
			}
		})
	}
}

func TestCustomPipelineFiles(t *testing.T) {
	files := func(name, contents string) *smodel.CIRequest {
		return &smodel.CIRequest{CiFiles: customFiles(map[string]interface{}{name: contents})}
	}
	for name, want := range map[string]bool{"a.yaml": true, "a.YML": true, "Makefile": false, "a.json": false} {
		if got := IsCustomPipeline(files(name, "")); got != want {
			t.Errorf("IsCustomPipeline with %s: got %t, want %t", name, got, want)
		}
	}
	if _, err := ValidateCustomPipeline(files("tasks.yaml", readTemplate(t, "multiple-manifest.yaml"))); err != nil {
		t.Errorf("sample multiple-manifest.yaml: %v", err)
	}
	if _, err := ValidateCustomPipeline(files("tasks.yaml", "kind: Nope\n")); err == nil {
		t.Error("invalid manifest was accepted")
	}
}

// TestBuildArguments runs the build step's own script with a fake docker that
// records its arguments.
func TestBuildArguments(t *testing.T) {
	task := &v1.Task{}
	if err := yaml.Unmarshal([]byte(readTemplate(t, "task-build-push.yaml")), task); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, names, dockerfile string
		want                    []string
	}{
		{"no CI variables", "", "FROM a\nARG A", nil},
		{"not declared", "A B", "FROM a\nRUN echo $A", nil},
		{"declared", "A B", "ARG A\nFROM a\nARG B=1", []string{"A", "B"}},
		{"multi-stage", "A", "FROM a AS x\nFROM b\nARG A", []string{"A"}},
		{"several on one line", "A B C", "FROM a\nARG A=1 B C=\"x\"", []string{"A", "B", "C"}},
		{"lower case and tabs", "A", "FROM a\n\targ\tA", []string{"A"}},
		{"line continuation", "A B", "FROM a\nARG A=1 \\\n  B=2", []string{"A", "B"}},
		{"trailing backslash at end", "A", "FROM a\nARG A \\", []string{"A"}},
		{"CRLF", "A", "FROM a\r\nARG A\r\n", []string{"A"}},
		{"commented out", "A", "FROM a\n# ARG A", nil},
		{"whole names only", "API", "FROM a\nARG API_URL\nARG MY_API\nARGS API", nil},
		{"names like options", "file f", "FROM a\nARG file\nARG f", []string{"file", "f"}},
		{"template settings are not CI variables", "A", "ARG BASE_IMAGE\nFROM $BASE_IMAGE", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, "docker.log")
			stub := "#!/bin/sh\n[ \"$1\" = build ] || exit 0\nprintf '%s\\n' \"$@\" > '" + log + "'\n"
			if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(stub), 0o755); err != nil { //nolint:gosec // must be executable
				t.Fatal(err)
			}
			script := strings.ReplaceAll(task.Spec.Steps[0].Script, "/workspace/workspace/", dir)
			command := exec.CommandContext(t.Context(), "sh", "-c", script)
			command.Env = []string{
				"PATH=" + dir + ":" + os.Getenv("PATH"), "DOCKER_URL=example.com/app:1",
				"DOCKER_FILE=" + encode(tt.dockerfile), ciVariableNamesEnv + "=" + tt.names,
			}
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, output)
			}
			got, err := os.ReadFile(log)
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"build", ".", "-t", "example.com/app:1"}
			for _, name := range tt.want {
				want = append(want, "--build-arg", name)
			}
			if !reflect.DeepEqual(strings.Fields(string(got)), want) {
				t.Errorf("docker got %q, want %q", strings.Fields(string(got)), want)
			}
		})
	}
}

func encode(text string) string {
	return base64.StdEncoding.EncodeToString([]byte(text))
}

func TestAddCIVariables(t *testing.T) {
	newTask := func() *v1.Task {
		return &v1.Task{Spec: v1.TaskSpec{Steps: []v1.Step{
			{Name: "with-env", Env: []corev1.EnvVar{plain("A", "step")}},
			{Name: "without-env"},
		}}}
	}

	t.Run("no CI variables leaves steps unchanged", func(t *testing.T) {
		task := newTask()
		addCIVariables(task, nil)
		if want := newTask(); !reflect.DeepEqual(task, want) {
			t.Errorf("got %+v, want %+v", task, want)
		}
	})

	t.Run("adds variables, step settings win", func(t *testing.T) {
		task := newTask()
		addCIVariables(task, []corev1.EnvVar{plain("A", "ci"), plain("B", "ci")})
		if want := []corev1.EnvVar{plain("A", "step"), plain("B", "ci"), plain(ciVariableNamesEnv, "B")}; !reflect.DeepEqual(task.Spec.Steps[0].Env, want) {
			t.Errorf("with-env: got %+v, want %+v", task.Spec.Steps[0].Env, want)
		}
		if want := []corev1.EnvVar{plain("A", "ci"), plain("B", "ci"), plain(ciVariableNamesEnv, "A B")}; !reflect.DeepEqual(task.Spec.Steps[1].Env, want) {
			t.Errorf("without-env: got %+v, want %+v", task.Spec.Steps[1].Env, want)
		}
	})

	t.Run("CI_VARIABLE_NAMES is reserved, a step's own value is kept", func(t *testing.T) {
		task := &v1.Task{Spec: v1.TaskSpec{Steps: []v1.Step{{Env: []corev1.EnvVar{plain(ciVariableNamesEnv, "step")}}, {}}}}
		addCIVariables(task, []corev1.EnvVar{plain("B", "ci"), plain(ciVariableNamesEnv, "ci")})
		if want := []corev1.EnvVar{plain(ciVariableNamesEnv, "step"), plain("B", "ci")}; !reflect.DeepEqual(task.Spec.Steps[0].Env, want) {
			t.Errorf("step with its own value: got %+v, want %+v", task.Spec.Steps[0].Env, want)
		}
		if want := []corev1.EnvVar{plain("B", "ci"), plain(ciVariableNamesEnv, "B")}; !reflect.DeepEqual(task.Spec.Steps[1].Env, want) {
			t.Errorf("step without: got %+v, want %+v", task.Spec.Steps[1].Env, want)
		}
	})

	t.Run("steps do not share env", func(t *testing.T) {
		task := &v1.Task{Spec: v1.TaskSpec{Steps: []v1.Step{{Name: "one"}, {Name: "two"}}}}
		ciVariables := []corev1.EnvVar{plain("B", "ci")}
		addCIVariables(task, ciVariables)
		task.Spec.Steps[0].Env[0].Value = "changed"
		if got := task.Spec.Steps[1].Env[0].Value + ciVariables[0].Value; strings.Contains(got, "changed") {
			t.Error("changing one step's env changed another's")
		}
	})
}
