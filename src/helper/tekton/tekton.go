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
	"fmt"

	"github.com/berrybytes/01cloud-tekton-ci/model"
	"github.com/sirupsen/logrus"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type TektonCrd struct {
	model.Pipeline
}

type TektonInterface interface {
	CreateCIPipeline(ctx context.Context) (*model.CIPipeline, error)
	DeleteCIPipeline(ctx context.Context, name string) error
	GetCIPipeline(ctx context.Context, pr *v1.PipelineRun) *model.CIPipeline
	StopCIPipeline(ctx context.Context) (*v1.PipelineRun, error)
}

func NewTektonCrd(crd model.Pipeline) TektonInterface {
	return &TektonCrd{crd}
}

func (tkn *TektonCrd) CreateCIPipeline(ctx context.Context) (*model.CIPipeline, error) {
	ci := &model.CIPipeline{}
	// Every kind of pipeline reads the CI variables from this secret.
	if tkn.Input.RunScript != "" {
		err := tkn.CreateCISecret(ctx)
		if err != nil {
			return ci, fmt.Errorf("save CI variables in namespace %s: %w", tkn.Input.Namespace, err)
		}
	}

	// If zerone custom ci pipeline is present and apply those zerone custom ci pipeline.
	isCutsomPipeline := IsCustomPipeline(tkn.Input)
	if isCutsomPipeline {
		files, err := ValidateCustomPipeline(tkn.Input)
		if err != nil {
			return ci, err
		}
		pipelineRun, _, err := tkn.ApplyCustomCIFiles(ctx, files)
		if err != nil {
			logrus.Error("error occurs custom pipeline ", err)
			return ci, err
		}
		ci = tkn.GetCIPipeline(ctx, pipelineRun)
		return ci, nil
	}
	// If zerone custom ci pipeline is absent and apply default zerone custom ci pipeline.
	pipeline, err := tkn.CreatePipeline(ctx)
	if err != nil {
		logrus.Error("error occurs on create pipeline ", err)
		return ci, err
	}
	pipelineRun, err := tkn.CreatePipelineRun(pipeline.Name)
	if err != nil {
		logrus.Error("error occurs on create pipeline-run ", err)
		return ci, err
	}
	ci = tkn.GetCIPipeline(ctx, pipelineRun)
	return ci, nil
}

func (p *TektonCrd) GetCIPipeline(ctx context.Context, pr *v1.PipelineRun) *model.CIPipeline {
	tasks := []model.Task{}
	c := &model.CIPipeline{}
	pipeline, err := p.TektonClient.TektonV1().Pipelines(p.Input.Namespace).Get(ctx, pr.Spec.PipelineRef.Name, metav1.GetOptions{})
	if err != nil {
		logrus.Error(err)
	}
	if pipeline == nil || pipeline.Spec.Tasks == nil {
		return nil
	}
	for _, task := range pipeline.Spec.Tasks {
		getTask, err := p.TektonClient.TektonV1().Tasks(p.Input.Namespace).Get(ctx, task.TaskRef.Name, metav1.GetOptions{})
		if err != nil {
			logrus.Error(err)
		}
		steps := getTaskSteps(getTask)
		tasks = append(tasks, model.Task{
			Name:     getTask.Name,
			Status:   "Pending",
			Steps:    steps,
			RunAfter: task.RunAfter,
		})
	}
	c.GetCustomPipeline(pr, tasks)
	return c
}

func (tkn *TektonCrd) DeleteCIPipeline(ctx context.Context, name string) error {
	err := tkn.DeletePipelineRun(ctx, name)
	if err != nil {
		logrus.Error("error occurs on delete pipeline-run ", err)
		return err
	}
	return nil
}

func (tkn *TektonCrd) StopCIPipeline(ctx context.Context) (*v1.PipelineRun, error) {
	return tkn.stopPipelineRun(ctx)
}
