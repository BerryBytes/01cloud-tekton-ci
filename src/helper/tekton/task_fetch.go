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
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/berrybytes/01cloud-tekton-ci/src/helper"
	"github.com/sirupsen/logrus"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/scale/scheme"
)

func (plController *TektonCrd) CreatebuildPushTask() (*v1.Task, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	stream, err := os.ReadFile(os.Getenv("TEKTON_FILE_PATH") + "/task-build-push.yaml")
	if err != nil {
		logrus.Error("error occur on read file :: ", err)
		return nil, err
	}
	obj, gKV, err := decode(stream, nil, nil)
	if err != nil {
		return nil, err
	}
	if gKV.Kind == "Task" {
		task := obj.(*v1.Task)
		if plController.Input.RunScript != "" {
			envSecret, err := plController.GetCISecret(context.Background(), fmt.Sprintf("secret-%s", plController.Input.Namespace))
			if err == nil {
				for i := range task.Spec.Steps {
					task.Spec.Steps[i].Env = envSecret
				}
			}
		}
		err = plController.applyTask(task)
		if err != nil {
			return nil, err
		}
		return task, nil
	}
	return nil, err
}

func (plController *TektonCrd) CreateCustomTask(name string) (*v1.Task, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	stream, err := os.ReadFile(os.Getenv("TEKTON_FILE_PATH") + "/task-custom.yaml")
	if err != nil {
		logrus.Error("error occur on read file :: ", err)
		return nil, err
	}
	obj, gKV, err := decode(stream, nil, nil)
	if err != nil {
		return nil, err
	}
	if gKV.Kind == "Task" {
		task := obj.(*v1.Task)
		task.Name = strings.ToLower(name)
		task.Spec.Steps[0].Name = strings.ToLower(name)
		err = plController.applyTask(task)
		if err != nil {
			return nil, err
		}
		return task, nil
	}
	return nil, err
}

func (plController *TektonCrd) CreateGitCloneTask() (*v1.Task, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	stream, err := os.ReadFile(os.Getenv("TEKTON_FILE_PATH") + "/task-clone.yaml")
	if err != nil {
		logrus.Error("error occur on read file :: ", err)
		return nil, err
	}
	obj, gKV, err := decode(stream, nil, nil)
	if err != nil {
		return nil, err
	}
	if gKV.Kind == "Task" {
		task := obj.(*v1.Task)
		err = plController.applyTask(task)
		if err != nil {
			logrus.Infof("error occur on create %s task. ", err)
			return nil, err
		}
		return task, nil
	}
	return nil, err
}

func (plController *TektonCrd) GetBuildPushPipelineTask(runAfter string) (*v1.PipelineTask, error) {
	after := []string{runAfter}
	if runAfter == "" {
		after = []string{}
	}
	if plController.Input.BuildScript == "" {
		return nil, errors.New("dockerfile not found. ")
	}
	dockerIgnore := fmt.Sprintf("%s/.dockerignore", plController.Input.PluginUrl)
	dockerIgnoreFile, err := os.ReadFile(dockerIgnore)
	if err != nil {
		dockerIgnoreFile = []byte(".git")
	}
	dockerfile := plController.Input.BuildScript
	di := string(dockerIgnoreFile)
	destination := fmt.Sprintf("%s:%s", plController.Input.RepositoryImage.Name, plController.Input.RepositoryImage.Tag)
	return &v1.PipelineTask{
		Name: "build-push",
		Workspaces: []v1.WorkspacePipelineTaskBinding{
			{
				Name:      "workspace",
				Workspace: "workspace",
			},
		},
		TaskRef: &v1.TaskRef{
			Name: "build-push-docker-image",
		},
		Params: []v1.Param{
			{
				Name:  "docker_user",
				Value: *v1.NewStructuredValues(plController.Input.ImageRepoUsername),
			},
			{
				Name:  "docker_token",
				Value: *v1.NewStructuredValues(plController.Input.ImageRepoPassword),
			},
			{
				Name:  "dockerfile",
				Value: *v1.NewStructuredValues(dockerfile),
			},
			{
				Name:  "dockerignore",
				Value: *v1.NewStructuredValues(di),
			},
			{
				Name:  "base_image",
				Value: *v1.NewStructuredValues(plController.Input.BaseImage),
			},
			{
				Name:  "base_tag",
				Value: *v1.NewStructuredValues(plController.Input.BaseTag),
			},
			{
				Name:  "docker_service",
				Value: *v1.NewStructuredValues(plController.Input.ImageRepoService),
			},
			{
				Name:  "destination",
				Value: *v1.NewStructuredValues(destination),
			},
		},
		RunAfter: after,
	}, nil
}

func (plController *TektonCrd) GetGitClonePipelineTask() (*v1.PipelineTask, error) {
	url := strings.Split(plController.Input.GitUrl, "://")
	if len(url) < 2 {
		return nil, fmt.Errorf("invalid git url :: %s", plController.Input.GitUrl)
	}
	gitUrl := fmt.Sprintf("https://%s:%s@%s", plController.Input.GitUserName, plController.Input.GitAccessToken, url[1])
	subDir := "/"
	if plController.Input.SubDirectory != "" {
		subDir = fmt.Sprintf("/%s/", plController.Input.SubDirectory)
	}
	return &v1.PipelineTask{
		Name: "git-clone",
		Workspaces: []v1.WorkspacePipelineTaskBinding{
			{
				Name:      "workspace",
				Workspace: "workspace",
			},
		},
		TaskRef: &v1.TaskRef{
			Name: "git-clone",
		},
		Params: []v1.Param{
			{
				Name:  "repo",
				Value: *v1.NewStructuredValues(gitUrl),
			},
			{
				Name:  "revision",
				Value: *v1.NewStructuredValues(plController.Input.GitBranch),
			},
			{
				Name:  "sub_directory",
				Value: *v1.NewStructuredValues(subDir),
			},
		},
	}, nil
}

func (plController *TektonCrd) GetCustomPipelineTask(data helper.CiSteps, runAfter string) v1.PipelineTask {
	after := []string{runAfter}
	if runAfter == "" {
		after = []string{}
	}
	return v1.PipelineTask{
		Name: data.Name,
		Workspaces: []v1.WorkspacePipelineTaskBinding{
			{
				Name:      "workspace",
				Workspace: "workspace",
			},
		},
		TaskRef: &v1.TaskRef{
			Name: data.Name,
		},
		Params: []v1.Param{
			{
				Name:  "step_name",
				Value: *v1.NewStructuredValues(data.Name),
			},
			{
				Name:  "step_command",
				Value: *v1.NewStructuredValues(data.Command),
			},
			{
				Name:  "base_image",
				Value: *v1.NewStructuredValues(plController.Input.BaseImage),
			},
			{
				Name:  "base_tag",
				Value: *v1.NewStructuredValues(plController.Input.BaseTag),
			},
		},
		RunAfter: after,
	}
}

func GetDockerFile(pluginUrl, buildScript, runScript string) (string, error) {
	if len(buildScript) > 0 && len(runScript) > 0 {
		buildScript = strings.ReplaceAll(strings.TrimSpace(buildScript), "\n", ";")
		buildScript = strings.ReplaceAll(buildScript, "\"", "\\\"")
		buildScript = strings.ReplaceAll(buildScript, "$", "\\$")
		runScript = strings.ReplaceAll(strings.TrimSpace(runScript), "\n", ";")
		runScript = strings.ReplaceAll(runScript, "\"", "\\\"")
		runScript = strings.ReplaceAll(runScript, "$", "\\$")
		docker := "FROM $BASE_IMAGE:$BASE_TAG \n" +
			"WORKDIR /app \n" +
			"COPY . . \n" +
			"RUN " + buildScript + "\n" +
			"CMD " + runScript
		return docker, nil
	}
	dockerFile := fmt.Sprintf("%s/Dockerfile", pluginUrl)
	dockerFileString, err := os.ReadFile(dockerFile)
	if err != nil {
		return "", err
	}
	return string(dockerFileString), nil
}

func (p *TektonCrd) CreateOrUpdateTask(ctx context.Context, task *v1.Task) (*v1.Task, error) {
	namespace := p.Input.Namespace
	getPipelineRun, err := p.TektonClient.TektonV1().Tasks(p.Input.Namespace).Get(context.Background(), task.Name, metav1.GetOptions{})
	if err != nil {
		createdPipelineRun, err := p.TektonClient.TektonV1().Tasks(p.Input.Namespace).Create(context.Background(), task, metav1.CreateOptions{})
		if err != nil {
			return nil, err
		}
		logrus.Infof("Task %s created on %s namepspace.", createdPipelineRun.Name, namespace)
		return createdPipelineRun, err
	}
	task.ResourceVersion = getPipelineRun.ResourceVersion
	updatedPipelineRun, err := p.TektonClient.TektonV1().Tasks(p.Input.Namespace).Update(context.Background(), task, metav1.UpdateOptions{})
	if err != nil {
		return getPipelineRun, err
	}
	logrus.Infof("Task %s updated in namespace %s.", updatedPipelineRun.Name, namespace)
	return updatedPipelineRun, nil
}

func (p *TektonCrd) CreateOrUpdateTaskRun(ctx context.Context, tr *v1.TaskRun) (*v1.TaskRun, error) {
	namespace := p.Input.Namespace
	getTaskRun, err := p.TektonClient.TektonV1().TaskRuns(p.Input.Namespace).Get(context.Background(), tr.Name, metav1.GetOptions{})
	if err != nil {
		createdTaskRun, err := p.TektonClient.TektonV1().TaskRuns(p.Input.Namespace).Create(context.Background(), tr, metav1.CreateOptions{})
		if err != nil {
			return nil, err
		}
		logrus.Infof("TaskRun %s created on %s namepspace.", createdTaskRun.Name, namespace)
		return createdTaskRun, err
	}
	tr.ResourceVersion = getTaskRun.ResourceVersion
	updatedTaskRun, err := p.TektonClient.TektonV1().TaskRuns(p.Input.Namespace).Update(context.Background(), tr, metav1.UpdateOptions{})
	if err != nil {
		return getTaskRun, err
	}
	logrus.Infof("TaskRun %s updated in namespace %s.", updatedTaskRun.Name, namespace)
	return updatedTaskRun, nil
}
