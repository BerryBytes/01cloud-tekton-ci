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
	"os"

	"github.com/berrybytes/01cloud-tekton-ci/src/helper"
	"github.com/sirupsen/logrus"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/scale/scheme"
)

func (plController *TektonCrd) CreatePipeline(ctx context.Context) (*v1.Pipeline, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	yamlInput := os.Getenv("TEKTON_FILE_PATH") + "/pipeline.yaml"
	stream, err := os.ReadFile(yamlInput)
	if err != nil {
		logrus.Error("error occur on read file :: ", err)
		return nil, err
	}
	obj, gKV, err := decode(stream, nil, nil)
	if err != nil {
		return nil, err
	}
	if gKV.Kind == "Pipeline" {
		pipeline := obj.(*v1.Pipeline)
		tasks := []v1.PipelineTask{}
		gitCloneTask, err := plController.GetGitClonePipelineTask()
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, *gitCloneTask)
		oTasks, err := plController.GetPipelineTask(ctx, gitCloneTask.Name)
		if err != nil {
			return nil, err
		}
		pipeline.Spec.Tasks = append(tasks, oTasks...)
		err = plController.applyPipeline(ctx, pipeline)
		if err != nil {
			return nil, err
		}
		return pipeline, nil
	}
	return nil, err
}

func (plController *TektonCrd) GetPipelineTask(ctx context.Context, runAfter string) ([]v1.PipelineTask, error) {
	customPipelineTask := []v1.PipelineTask{}
	_, err := plController.CreateGitCloneTask()
	if err != nil {
		logrus.Error("error occurs on git clone task ", err)
		return nil, err
	}
	if plController.Input.CISteps != nil {
		ciSteps, err := helper.GetCiSteps(plController.Input.CISteps)
		if err == nil {
			for _, data := range ciSteps {
				_, err := plController.CreateCustomTask(ctx, data.Name)
				if err != nil {
					return nil, fmt.Errorf("create task for custom step %s: %w", data.Name, err)
				}
				customPipelineTask = append(customPipelineTask, plController.GetCustomPipelineTask(data, runAfter))
				runAfter = data.Name
			}
		}
	}
	_, err = plController.CreatebuildPushTask(ctx)
	if err != nil {
		logrus.Error("error occurs on build push task ", err)
		return nil, err
	}
	buildPushTask, err := plController.GetBuildPushPipelineTask(runAfter)
	if err != nil {
		return nil, err
	}
	customPipelineTask = append(customPipelineTask, *buildPushTask)
	return customPipelineTask, nil
}

func (p *TektonCrd) CreateOrUpdatePipeline(ctx context.Context, pipeline *v1.Pipeline) (*v1.Pipeline, error) {
	namespace := p.Input.Namespace
	getPipeline, err := p.TektonClient.TektonV1().Pipelines(p.Input.Namespace).Get(context.Background(), pipeline.Name, metav1.GetOptions{})
	if err != nil {
		createdPipeline, err := p.TektonClient.TektonV1().Pipelines(p.Input.Namespace).Create(context.Background(), pipeline, metav1.CreateOptions{})
		if err != nil {
			return nil, err
		}
		logrus.Infof("Pipeline %s created on %s namepspace.", createdPipeline.Name, namespace)
		return createdPipeline, err
	}
	pipeline.ResourceVersion = getPipeline.ResourceVersion
	updatedPipeline, err := p.TektonClient.TektonV1().Pipelines(p.Input.Namespace).Update(context.Background(), pipeline, metav1.UpdateOptions{})
	if err != nil {
		return getPipeline, err
	}
	logrus.Infof("Pipeline %s updated in namespace %s.", updatedPipeline.Name, namespace)
	return updatedPipeline, nil
}
