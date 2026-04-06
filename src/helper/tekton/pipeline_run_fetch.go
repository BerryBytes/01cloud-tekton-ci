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
	"os"

	"github.com/sirupsen/logrus"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/scale/scheme"
)

// This file is responsible for fetch pipeline-run crd
func (plController *TektonCrd) CreatePipelineRun(name string) (*v1.PipelineRun, error) {
	sch := runtime.NewScheme()
	_ = scheme.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	decode := serializer.NewCodecFactory(sch).UniversalDeserializer().Decode
	yamlInput := os.Getenv("TEKTON_FILE_PATH") + "/pipelinerun.yaml"
	stream, err := os.ReadFile(yamlInput)
	if err != nil {
		logrus.Error("error occur on read file :: ", err)
		return nil, err
	}
	obj, gKV, err := decode(stream, nil, nil)
	if err != nil {
		return nil, err
	}
	if gKV.Kind == "PipelineRun" {
		pl := obj.(*v1.PipelineRun)
		if pl.Spec.PipelineRef != nil {
			pl.Spec.PipelineRef.Name = name
		}
		pr, err := plController.applyPipelineRun(pl)
		if err != nil {
			return nil, err
		}
		return pr, nil
	}
	return nil, err
}

func (plController *TektonCrd) DeletePipelineRun(ctx context.Context, name string) error {
	_, err := plController.TektonClient.TektonV1().PipelineRuns(plController.Input.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		err := plController.TektonClient.TektonV1().PipelineRuns(plController.Input.Namespace).Delete(ctx, name, metav1.DeleteOptions{})
		if err != nil {
			logrus.Errorf("error occur on delete %v pipeline run.", err)
			return err
		}
	}
	return err
}

func (plController *TektonCrd) stopPipelineRun(ctx context.Context) (*v1.PipelineRun, error) {
	input := plController.Input
	pipelineRun, err := plController.TektonClient.TektonV1().PipelineRuns(input.Namespace).Get(ctx, input.Name, metav1.GetOptions{})

	// To gracefully stop a PipelineRun that’s currently executing,
	// update its definition to mark it as “StoppedRunFinally.
	pipelineRun.Spec.Status = v1.PipelineRunSpecStatus("Cancelled")

	if err == nil {
		updatedPR, err := plController.TektonClient.TektonV1().PipelineRuns(input.Namespace).Update(ctx, pipelineRun, metav1.UpdateOptions{})
		if err != nil {
			logrus.Errorf("error occur on configured %v pipeline run.", err)
			return pipelineRun, err
		}
		return updatedPR, err
	}
	return pipelineRun, err
}

func (p *TektonCrd) CreateOrUpdatePipelineRun(ctx context.Context, pr *v1.PipelineRun) (*v1.PipelineRun, error) {
	namespace := p.Input.Namespace
	logrus.Info("Pipeline run name ", pr.Name)
	getPipelineRun, err := p.TektonClient.TektonV1().PipelineRuns(p.Input.Namespace).Get(context.Background(), pr.Name, metav1.GetOptions{})
	if err != nil {
		createdPipelineRun, err := p.TektonClient.TektonV1().PipelineRuns(p.Input.Namespace).Create(context.Background(), pr, metav1.CreateOptions{})
		if err != nil {
			return nil, err
		}
		logrus.Infof("PipelineRun %s created on %s namepspace.", createdPipelineRun.Name, namespace)
		return createdPipelineRun, err
	}
	pr.ResourceVersion = getPipelineRun.ResourceVersion
	updatedPipelineRun, err := p.TektonClient.TektonV1().PipelineRuns(p.Input.Namespace).Update(context.Background(), pr, metav1.UpdateOptions{})
	if err != nil {
		return getPipelineRun, err
	}
	logrus.Infof("PipelineRun %s updated in namespace %s.", updatedPipelineRun.Name, namespace)
	return updatedPipelineRun, nil
}
