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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/berrybytes/01cloud-tekton-ci/model"
	"github.com/sirupsen/logrus"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	corev1 "k8s.io/api/core/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/scale/scheme"
)

func NewCIStorePipeline(input *smodel.CIRequest, cipipeline interface{}, status string) smodel.PublishDataCi {
	data := model.CIPipeline{}
	err := ConvertType(cipipeline, &data)
	if err != nil {
		return smodel.PublishDataCi{}
	}
	return smodel.PublishDataCi{
		Name:      data.Runner,
		Namespace: input.Namespace,
		CIRequest: input,
		Pipeline:  data,
		CloneEnv:  input.CloneEnv,
	}
}

func (plController *TektonCrd) ApplyCustomCIFiles(ctx context.Context, files map[string]interface{}) (*v1.PipelineRun, *v1.Pipeline, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	_ = corev1.AddToScheme(sch)
	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	newPr := &v1.PipelineRun{}
	pipeline := &v1.Pipeline{}
	// taskRun := &v1.TaskRun{}
	var err error
	for name, contents := range files {
		logrus.Debugf("CI FILES ::%s ::\n%s ", name, contents)
		manifests, err := splitManifests(contents.(string))
		if err != nil {
			return nil, nil, fmt.Errorf("read custom pipeline file %s: %w", name, err)
		}
		// Process each manifest
		for _, manifest := range manifests {
			obj, gKV, err := decode(manifest, nil, nil)
			if err != nil {
				logrus.Error("Error in custom gkv parse for ", name, err)
				continue
			}
			switch gKV.Kind {
			case "Secret":
				secret := obj.(*corev1.Secret)
				_, err = plController.CreateOrUpdateSecret(ctx, secret)
				if err != nil {
					return nil, nil, err
				}
			case "ConfigMap":
				configmap := obj.(*corev1.ConfigMap)
				_, err = plController.CreateOrUpdateConfigMap(ctx, configmap)
				if err != nil {
					return nil, nil, err
				}
			case "PersistentVolumeClaim":
				pvc := obj.(*corev1.PersistentVolumeClaim)
				_, err = plController.CreateOrUpdatePersistVolumeClaim(ctx, pvc)
				if err != nil {
					return nil, nil, err
				}
			case "Task":
				task := obj.(*v1.Task)
				if err := plController.injectCIVariables(ctx, task); err != nil {
					return nil, nil, err
				}
				_, err = plController.CreateOrUpdateTask(ctx, task)
				if err != nil {
					return nil, nil, err
				}
			case "Pipeline":
				pipeline = obj.(*v1.Pipeline)
				pipeline, err = plController.CreateOrUpdatePipeline(ctx, pipeline)
				if err != nil {
					return nil, nil, err
				}
			// case "TaskRun":
			// 	tr := obj.(*v1.TaskRun)
			// 	taskRun = tr
			case "PipelineRun":
				pr := obj.(*v1.PipelineRun)
				newPr = pr
			}
		}
	}
	if newPr != nil && newPr.GenerateName != "" || newPr.Name != "" {
		newPr, err = plController.CreateOrUpdatePipelineRun(ctx, newPr)
		if err != nil {
			return nil, nil, err
		}
	}
	// if taskRun != nil {
	// 	taskRun, err = plController.CreateOrUpdateTaskRun(ctx, taskRun)
	// 	if err != nil {
	// 		return nil, nil, err
	// 	}
	// 	logrus.Info("Task Run created :: ", taskRun.Name)
	// }

	return newPr, pipeline, nil
}

func (plController *TektonCrd) applyTask(task *v1.Task) error {
	getTask, err := plController.TektonClient.TektonV1().Tasks(plController.Input.Namespace).Get(context.Background(), task.Name, metav1.GetOptions{})
	if err == nil {
		task.ResourceVersion = getTask.ResourceVersion
		_, err = plController.TektonClient.TektonV1().Tasks(plController.Input.Namespace).Update(context.Background(), task, metav1.UpdateOptions{})
		if err != nil {
			logrus.Infof("error occur on update %s task. ", err)
			return err
		}
		return err
		// err = plController.TektonClient.TektonV1().Tasks(plController.Input.Namespace).Delete(context.Background(), task.Name, metav1.DeleteOptions{})
		// if err != nil {
		// 	logrus.Infof("error occur on delete %s task. ", err)
		// 	return err
		// }
	}
	task, err = plController.TektonClient.TektonV1().Tasks(plController.Input.Namespace).Create(context.Background(), task, metav1.CreateOptions{})
	if err != nil {
		logrus.Infof("error occur on create %s task. ", err)
		return err
	}
	logrus.Infof("successfully created %s task. ", task.Name)
	return nil
}

func (plController *TektonCrd) applyPipeline(ctx context.Context, pipeline *v1.Pipeline) error {
	getPipeline, err := plController.TektonClient.TektonV1().Pipelines(plController.Input.Namespace).Get(ctx, pipeline.Name, metav1.GetOptions{})
	if err == nil {
		pipeline.ResourceVersion = getPipeline.ResourceVersion
		_, err := plController.TektonClient.TektonV1().Pipelines(plController.Input.Namespace).Update(ctx, pipeline, metav1.UpdateOptions{})
		if err != nil {
			logrus.Infof("error occur on update %s pipeline. ", err)
			return err
		}
		return err
		// err = plController.TektonClient.TektonV1().Pipelines(plController.Input.Namespace).Delete(ctx, pipeline.Name, metav1.DeleteOptions{})
		// if err != nil {
		// 	logrus.Infof("error occur on delete %s pipeline. ", err)
		// 	return err
		// }
	}
	pipeline, err = plController.TektonClient.TektonV1().Pipelines(plController.Input.Namespace).Create(context.Background(), pipeline, metav1.CreateOptions{})
	if err != nil {
		logrus.Infof("error occur on create %s pipeline. ", err)
		return err
	}
	logrus.Infof("successfully created %s pipeline. ", pipeline.Name)
	return nil
}

func (plController *TektonCrd) applyPipelineRun(pr *v1.PipelineRun) (*v1.PipelineRun, error) {
	// pipelineRuns, err := plController.TektonClient.TektonV1().PipelineRuns(plController.Input.Namespace).List(context.Background(), metav1.ListOptions{})
	// if err == nil && len(pipelineRuns.Items) > 0 {
	// 	for _, pipelineRun := range pipelineRuns.Items {
	// 		err = plController.TektonClient.TektonV1().PipelineRuns(plController.Input.Namespace).Delete(context.Background(), pipelineRun.Name, metav1.DeleteOptions{})
	// 		if err != nil {
	// 			logrus.Infof("error occur on delete %s pipelinerun. ", err)
	// 			continue
	// 		}
	// 		ciPipeline := plController.GetCIPipeline(&pipelineRun)
	// 		data := NewCIStorePipeline(plController.Input, ciPipeline, "Failed")
	// 		err := plController.StoreClient.CIMetric().UpdateMetrics(plController.Input.Namespace, model.Aborted)
	// 		if err != nil {
	// 			logrus.Error("error occur update pipeline metrics :: ", err)
	// 		}
	// 		err = plController.StoreClient.CIWOrkflow().UpdateWorkflow(data)
	// 		if err != nil {
	// 			logrus.Error("error occur update pipelinee :: ", err)
	// 		}
	// 	}
	// 	time.Sleep(3 * time.Second)
	// }
	pruns, err := plController.TektonClient.TektonV1().PipelineRuns(plController.Input.Namespace).Create(context.Background(), pr, metav1.CreateOptions{})
	if err != nil {
		logrus.Infof("error occur on create %s pipelinerun. ", err)
		return nil, err
	}
	logrus.Infof("successfully created %s pipelinerun. ", pr.Name)
	return pruns, nil
}

func (plController *TektonCrd) CreateOrUpdateSecret(ctx context.Context, secret *corev1.Secret) (*corev1.Secret, error) {
	namespace := plController.Input.Namespace
	getSecret, err := plController.ClientSet.CoreV1().Secrets(namespace).Get(ctx, secret.Name, metav1.GetOptions{})
	if err != nil {
		if k8serr.IsNotFound(err) {
			createSecret, err := plController.ClientSet.CoreV1().Secrets(namespace).Create(ctx, secret, metav1.CreateOptions{})
			if err != nil {
				return nil, err
			}
			logrus.Infof("Secret %s created in namespace %s\n", secret.Name, namespace)
			return createSecret, nil
		}
	}
	secret.Data = getSecret.Data
	updatedSecret, err := plController.ClientSet.CoreV1().Secrets(namespace).Update(ctx, secret, metav1.UpdateOptions{})
	if err != nil {
		return getSecret, err
	}
	logrus.Infof("Secret %s updated in namespace %s\n", secret.Name, namespace)
	return updatedSecret, nil
}

func (plController *TektonCrd) CreateOrUpdateConfigMap(ctx context.Context, configMap *corev1.ConfigMap) (*corev1.ConfigMap, error) {
	namespace := plController.Input.Namespace
	getConfigMap, err := plController.ClientSet.CoreV1().ConfigMaps(namespace).Get(ctx, configMap.Name, metav1.GetOptions{})
	if err != nil {
		if k8serr.IsNotFound(err) {
			createConfigmap, err := plController.ClientSet.CoreV1().ConfigMaps(namespace).Create(ctx, configMap, metav1.CreateOptions{})
			if err != nil {
				return nil, err
			}
			logrus.Infof("ConfigMap %s created in namespace %s\n", configMap.Name, namespace)
			return createConfigmap, nil
		}
	}
	configMap.Data = getConfigMap.Data
	updatedConfigMap, err := plController.ClientSet.CoreV1().ConfigMaps(namespace).Update(ctx, configMap, metav1.UpdateOptions{})
	if err != nil {
		return getConfigMap, err
	}
	logrus.Infof("ConfigMap %s updated in namespace %s\n", configMap.Name, namespace)
	return updatedConfigMap, nil
}

func (plController *TektonCrd) CreateOrUpdatePersistVolumeClaim(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	namespace := plController.Input.Namespace
	getPVC, err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	if err == nil {
		err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{})
		if err != nil {
			logrus.Errorf("Unable to %s delete PVC %v", getPVC.Name, err)
			return getPVC, err
		}
		time.Sleep(5 * time.Second)
	}
	createPvc, err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	logrus.Infof("PersistentVolumeClaim %s created in namespace %s\n", pvc.Name, namespace)
	return createPvc, err
}

func getTaskSteps(task *v1.Task) []model.Step {
	steps := []model.Step{}
	if task == nil || task.Spec.Steps == nil {
		return steps
	}
	for _, step := range task.Spec.Steps {
		steps = append(steps, model.Step{
			Name:   step.Name,
			Status: "Pending",
		})
	}
	return steps
}

func IsCustomPipeline(input *smodel.CIRequest) bool {
	if input.CiFiles == nil {
		return false
	}
	if files, ok := (*input.CiFiles)["ci_files"].(map[string]interface{}); ok {
		if len(files) > 0 {
			for name := range files {
				extension := filepath.Ext(name)
				extension = strings.ToLower(extension)
				if extension == ".yaml" || extension == ".yml" {
					return true
				}
			}
		}
	}
	return false
}

// splitManifests returns the documents of a YAML file, without those that hold
// only blank lines and comments.
func splitManifests(contents string) ([][]byte, error) {
	manifests := [][]byte{}
	reader := yaml.NewYAMLReader(bufio.NewReader(strings.NewReader(contents)))
	for {
		manifest, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return manifests, nil
		}
		if err != nil {
			return nil, err
		}
		for line := range strings.Lines(string(manifest)) {
			// The reader keeps a leading separator as part of the document.
			line = strings.TrimSpace(strings.TrimPrefix(line, "---"))
			if line != "" && !strings.HasPrefix(line, "#") {
				manifests = append(manifests, manifest)
				break
			}
		}
	}
}

func ValidateCustomPipeline(input *smodel.CIRequest) (map[string]interface{}, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	_ = corev1.AddToScheme(sch)

	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	files, ok := (*input.CiFiles)["ci_files"].(map[string]interface{})
	if ok {
		for name, contents := range files {
			manifests, err := splitManifests(contents.(string))
			if err != nil {
				return files, fmt.Errorf("read custom pipeline file %s: %w", name, err)
			}
			for _, manifest := range manifests {
				_, _, err := decode(manifest, nil, nil)
				if err != nil {
					logrus.Errorf("%s validation error :: %v ", name, err)
					err = fmt.Errorf("custom pipeline validation on %s failed error :: %v. ", name, err)
					return files, err
				}
			}

		}
	}
	return files, nil
}

func (plController *TektonCrd) CreateCISecret(ctx context.Context) error {
	namespace := plController.Input.Namespace
	name := plController.ciSecretName()
	mp := map[string]interface{}{}
	decoder := json.NewDecoder(strings.NewReader(plController.Input.RunScript))
	decoder.UseNumber() // keep numbers as written: 30000000, not 3e+07
	err := decoder.Decode(&mp)
	if err != nil {
		return err
	}
	data := map[string][]byte{}
	for key, value := range mp {
		data[key], err = ciVariableValue(value)
		if err != nil {
			return fmt.Errorf("CI variable %s: %w", key, err)
		}
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Data: data,
	}
	_, err = plController.ClientSet.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		_, err := plController.ClientSet.CoreV1().Secrets(namespace).Update(ctx, secret, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		return nil
	}
	_, err = plController.ClientSet.CoreV1().Secrets(namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	return nil
}

// ciVariableValue returns the text a step sees for a CI variable: strings as
// entered, null as empty and anything else as JSON.
func ciVariableValue(value interface{}) ([]byte, error) {
	switch value := value.(type) {
	case nil:
		return []byte{}, nil
	case string:
		return []byte(value), nil
	}
	buffer := bytes.Buffer{}
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(buffer.Bytes()), nil
}

func (plController *TektonCrd) ciSecretName() string {
	return fmt.Sprintf("secret-%s", plController.Input.Namespace)
}

func (plController *TektonCrd) GetCISecret(ctx context.Context, name string) ([]corev1.EnvVar, error) {
	namespace := plController.Input.Namespace
	envForm := []corev1.EnvVar{}
	secret, err := plController.ClientSet.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return envForm, err
	}
	for _, key := range slices.Sorted(maps.Keys(secret.Data)) {
		envForm = append(envForm, corev1.EnvVar{
			Name: key,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					Key: key,
					LocalObjectReference: corev1.LocalObjectReference{
						Name: name,
					},
				},
			},
		})
	}
	return envForm, nil
}

// injectCIVariables adds the app's CI variables, if it has any, to the task.
func (plController *TektonCrd) injectCIVariables(ctx context.Context, task *v1.Task) error {
	if plController.Input.RunScript == "" {
		return nil
	}
	ciVariables, err := plController.GetCISecret(ctx, plController.ciSecretName())
	if err != nil {
		return fmt.Errorf("load CI variables from secret %s/%s: %w", plController.Input.Namespace, plController.ciSecretName(), err)
	}
	addCIVariables(task, ciVariables)
	return nil
}

// ciVariableNamesEnv tells a step's script which of its variables are the app's
// CI variables. The build step uses it to choose the Docker build arguments.
const ciVariableNamesEnv = "CI_VARIABLE_NAMES"

// shellName matches names that are safe to use in a script. Kubernetes also
// allows others, such as "my.var", which are left out of CI_VARIABLE_NAMES.
var shellName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// addCIVariables adds the app's CI variables to every step of the task. A step
// keeps its own settings: a CI variable with the same name is skipped, so it
// can't replace values the step depends on, such as DOCKER_URL.
func addCIVariables(task *v1.Task, ciVariables []corev1.EnvVar) {
	for i := range task.Spec.Steps {
		step := &task.Spec.Steps[i]
		defined := map[string]bool{}
		for _, env := range step.Env {
			defined[env.Name] = true
		}
		stepSetsNames := defined[ciVariableNamesEnv]
		defined[ciVariableNamesEnv] = true
		names := []string{}
		for _, variable := range ciVariables {
			if defined[variable.Name] {
				logrus.Warnf("CI variable %s skipped: step %s already defines it", variable.Name, step.Name)
				continue
			}
			step.Env = append(step.Env, variable)
			if shellName.MatchString(variable.Name) {
				names = append(names, variable.Name)
			}
		}
		if len(names) > 0 && !stepSetsNames {
			step.Env = append(step.Env, corev1.EnvVar{Name: ciVariableNamesEnv, Value: strings.Join(names, " ")})
		}
	}
}

func ConvertType(input, output interface{}) error {
	b, err := json.Marshal(input)
	if err != nil {
		fmt.Println("json convert error :: ", err)
		return err
	}
	err = json.Unmarshal(b, output)
	if err != nil {
		fmt.Println("json unmarshal error :: ", err)
		return err
	}
	return nil
}
