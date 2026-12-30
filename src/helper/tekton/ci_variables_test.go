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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/berrybytes/01cloud-tekton-ci/model"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	"github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

const (
	testNamespace = "app-ci"
	testSecret    = "secret-app-ci"
	templateDir   = "../../../data.sample/v1"
)

// newTestController returns a controller whose CI secret holds ciVariables, and
// a function returning the Task last sent to the API server. With taskExists the
// server already has the Task, as on every pipeline run after the first.
func newTestController(t *testing.T, ciVariables map[string]string, taskExists bool) (*TektonCrd, func() *v1.Task) {
	t.Helper()
	const tasksPath = "/apis/tekton.dev/v1/namespaces/" + testNamespace + "/tasks"
	const taskPath = tasksPath + "/build-push-docker-image"

	var sent *v1.Task
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == taskPath && taskExists:
			_ = json.NewEncoder(w).Encode(&v1.Task{ObjectMeta: metav1.ObjectMeta{Name: "build-push-docker-image", ResourceVersion: "7"}})
		case r.Method == http.MethodGet && r.URL.Path == taskPath:
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonNotFound, Code: http.StatusNotFound})
		case r.Method == http.MethodPut && r.URL.Path == taskPath && taskExists,
			r.Method == http.MethodPost && r.URL.Path == tasksPath && !taskExists:
			task := &v1.Task{}
			if err := json.NewDecoder(r.Body).Decode(task); err != nil {
				t.Errorf("decode task: %v", err)
			}
			sent = task
			_ = json.NewEncoder(w).Encode(task)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)

	tektonClient, err := versioned.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	clientSet := fake.NewSimpleClientset()
	runScript := ""
	if len(ciVariables) > 0 {
		data := map[string][]byte{}
		for name, value := range ciVariables {
			data[name] = []byte(value)
		}
		clientSet = fake.NewSimpleClientset(&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: testSecret, Namespace: testNamespace},
			Data:       data,
		})
		script, err := json.Marshal(ciVariables)
		if err != nil {
			t.Fatal(err)
		}
		runScript = string(script)
	}
	controller := &TektonCrd{model.Pipeline{
		Input:        &smodel.CIRequest{Namespace: testNamespace, RunScript: runScript},
		ClientSet:    clientSet,
		TektonClient: tektonClient,
	}}
	return controller, func() *v1.Task {
		t.Helper()
		if sent == nil {
			t.Fatal("no task was sent to the API server")
		}
		return sent
	}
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

// checkBuildPushEnv expects both steps to have exactly the template's settings
// plus the given CI variables. Order is ignored: the CI variables come from a map.
func checkBuildPushEnv(t *testing.T, task *v1.Task, ciVariables ...string) {
	t.Helper()
	want := map[string]corev1.EnvVar{
		"DOCKER_USER":    plain("DOCKER_USER", "$(params.docker_user)"),
		"DOCKER_TOKEN":   plain("DOCKER_TOKEN", "$(params.docker_token)"),
		"DOCKER_SERVICE": plain("DOCKER_SERVICE", "$(params.docker_service)"),
		"DOCKER_FILE":    plain("DOCKER_FILE", "$(params.dockerfile)"),
		"DOCKER_IGNORE":  plain("DOCKER_IGNORE", "$(params.dockerignore)"),
		"DOCKER_URL":     plain("DOCKER_URL", "$(params.destination)"),
		"BASE_IMAGE":     plain("BASE_IMAGE", "$(params.base_image)"),
		"BASE_TAG":       plain("BASE_TAG", "$(params.base_tag)"),
	}
	for _, name := range ciVariables {
		want[name] = fromSecret(name)
	}
	if len(task.Spec.Steps) != 2 {
		t.Fatalf("got %d steps, want build and push", len(task.Spec.Steps))
	}
	for _, step := range task.Spec.Steps {
		got := map[string]corev1.EnvVar{}
		for _, env := range step.Env {
			if _, ok := got[env.Name]; ok {
				t.Errorf("step %s: %s is defined twice", step.Name, env.Name)
			}
			got[env.Name] = env
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("step %s env:\n got %+v\nwant %+v", step.Name, got, want)
		}
	}
}

// DOCKER_URL clashes with the template on purpose: the template must win.
var testCIVariables = map[string]string{
	"VITE_API_BASE_URL": "https://api.example.com",
	"NPM_CONFIG_LEVEL":  "warn",
	"DOCKER_URL":        "example.com/other:tag",
}

func TestCreatebuildPushTaskEnv(t *testing.T) {
	tests := []struct {
		name        string
		ciVariables map[string]string
		added       []string
		taskExists  bool
	}{
		{name: "no CI variables"},
		{name: "CI variables, new task", ciVariables: testCIVariables, added: []string{"VITE_API_BASE_URL", "NPM_CONFIG_LEVEL"}},
		{name: "CI variables, existing task", ciVariables: testCIVariables, added: []string{"VITE_API_BASE_URL", "NPM_CONFIG_LEVEL"}, taskExists: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TEKTON_FILE_PATH", templateDir)
			controller, sentTask := newTestController(t, tt.ciVariables, tt.taskExists)
			if _, err := controller.CreatebuildPushTask(); err != nil {
				t.Fatal(err)
			}
			checkBuildPushEnv(t, sentTask(), tt.added...)
		})
	}
}

func TestApplyCustomCIFilesKeepsStepEnv(t *testing.T) {
	manifest, err := os.ReadFile(filepath.Join(templateDir, "task-build-push.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	controller, sentTask := newTestController(t, testCIVariables, false)
	if _, _, err := controller.ApplyCustomCIFiles(t.Context(), map[string]interface{}{"task.yaml": string(manifest)}); err != nil {
		t.Fatal(err)
	}
	checkBuildPushEnv(t, sentTask(), "VITE_API_BASE_URL", "NPM_CONFIG_LEVEL")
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
		if want := []corev1.EnvVar{plain("A", "step"), plain("B", "ci")}; !reflect.DeepEqual(task.Spec.Steps[0].Env, want) {
			t.Errorf("with-env: got %+v, want %+v", task.Spec.Steps[0].Env, want)
		}
		if want := []corev1.EnvVar{plain("A", "ci"), plain("B", "ci")}; !reflect.DeepEqual(task.Spec.Steps[1].Env, want) {
			t.Errorf("without-env: got %+v, want %+v", task.Spec.Steps[1].Env, want)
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
