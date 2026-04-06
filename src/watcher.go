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

package connection_handler

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/berrybytes/01cloud-tekton-ci/model"
	"github.com/berrybytes/01cloud-tekton-ci/src/helper/tekton"
	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

// // WatchWorkflow watches the workflow live status
// //
// // It has 3 outcome phases
// // 1. Running ( whenever the build job is running )
// // 2. Completed ( If Job completes successfully
// // 3. Error ( If any failure occurred while building the job)
type CIPipelineChannel chan *model.CIPipeline

var mpContainer = map[string]bool{}

func (p *PipelineController) PipelineWatcher(ctx context.Context, ciPipeline *model.CIPipeline) error {
	logrus.Infof("Started pipeline watcher for %s namespace.", p.Input.Namespace)
	ciRequest := smodel.CIRequest{
		GitUrl:          p.Input.GitUrl,
		GitBranch:       p.Input.GitBranch,
		RepositoryImage: p.Input.RepositoryImage,
		Author:          p.Input.Author,
		CommitMessage:   p.Input.CommitMessage,
	}
	namespace := p.Input.Namespace
	watcher, err := p.TektonClient.TektonV1().PipelineRuns(namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector: fmt.Sprintf("metadata.name=%s", ciPipeline.Runner),
	})
	if err != nil {
		return fmt.Errorf("pipeline run failed :: %v", err)
	}
	var pr *v1.PipelineRun
	var ok bool
	cPipelineCh := make(CIPipelineChannel)
	defer watcher.Stop()
	defer close(cPipelineCh)
	for {
		select {
		case ch := <-watcher.ResultChan():
			if ch.Object == nil {
				logrus.Warn("channel object become nil")
				return nil
			}
			pr, ok = ch.Object.(*v1.PipelineRun)
			if !ok {
				logrus.Warn("Unexpected object type received in watcher event")
				continue
			}
			switch ch.Type {
			case watch.Deleted:
				logrus.Infof("PipelineRun %s deleted.", pr.Name)
				return nil
			case watch.Added, watch.Modified:
				ciPipeline.UpdatePipeline(pr)
				if pr.Status.PipelineSpec != nil {
					go p.WsConn.EmitWatcher(p.Input.EnvironmentId, map[string]interface{}{
						"pipeline":   ciPipeline,
						"ci_request": ciRequest}, pr.Name)
					for _, child := range pr.Status.ChildReferences {
						if _, ok := mpContainer[pr.Name+pr.Namespace+child.PipelineTaskName]; !ok {
							mpContainer[pr.Name+pr.Namespace+child.PipelineTaskName] = true
							logrus.Debugf("task %s with taskname  %s added", pr.Name, child.PipelineTaskName)
							time.Sleep(1 * time.Second)
							go func(c v1.ChildStatusReference) {
								cPipelineCh, err = p.TaskRunWatcher(ctx, ciPipeline, c.PipelineTaskName)
								if err != nil {
									logrus.Errorf("error from task run watcher %v", err)
								}
								for chPipeline := range cPipelineCh {
									logrus.Debugf("Pipeline Status ::%s Completion Time :: %v ", chPipeline.Status, chPipeline.CompletionTime)
									err = p.StoreClient.CIWOrkflow().UpdateWorkflow(p.GetPublishDataCi(chPipeline))
									if err != nil {
										logrus.Error("error updated pipline :: ", err)
									}
									ciPipeline = chPipeline
								}
							}(child)
						}
					}
				}
			}
		case <-ctx.Done():
			return nil
		}
		if !pr.Status.CompletionTime.IsZero() {
			ciPipeline.UpdatePipeline(pr)
			_ = p.MessageBroker.GetQueue().Publish("build-workflow-status", model.PublishMessage{
				Name:      ciPipeline.Runner,
				Namespace: ciPipeline.Namespace,
				Status:    ciPipeline.Status,
				IsCustomCI: func(input *smodel.CIRequest) bool {
					return tekton.IsCustomPipeline(input)
				}(p.Input),
				CloneEnv: p.Input.CloneEnv,
			})
			err = p.StoreClient.CIWOrkflow().UpdateWorkflow(p.GetPublishDataCi(ciPipeline))
			if err != nil {
				logrus.Error("error updated pipline :: ", err)
			}
			if ciPipeline.Status == "Succeeded" {
				logrus.Infof("pipeline %s succeeded.", ciPipeline.Runner)
				p.SendMessage(nil, true, "Build successful", ciPipeline.Namespace, "")
				_ = p.StoreClient.CIMetric().UpdateMetrics(ciPipeline.Namespace, model.Success)
				return nil
			} else {
				message := fmt.Sprintf("CI Pipeline Build %s, see CI/CD logs for more details", ciPipeline.Status)
				logrus.Infof("pipeline Runner :: %s :: Staus :: %s .", ciPipeline.Runner, ciPipeline.Status)
				p.SendMessage(nil, false, message, ciPipeline.Namespace, "")
				_ = p.StoreClient.CIMetric().UpdateMetrics(ciPipeline.Namespace, model.NotBuild)
				return fmt.Errorf("pipeline build failed :: %v", ciPipeline.Message)
			}
		}
	}
}

func (p *PipelineController) TaskRunWatcher(ctx context.Context, cPipeline *model.CIPipeline, name string) (CIPipelineChannel, error) {
	current := model.CurrentStatus{}
	currentTask := &model.Task{}
	cPipelineCh := make(CIPipelineChannel)
	plog := model.PieplineLogs{
		Name:   cPipeline.Runner,
		Status: cPipeline.Status,
	}
	currentStep := &model.Step{}
	tr, err := p.TektonClient.TektonV1().TaskRuns(p.Input.Namespace).Watch(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("tekton.dev/pipelineTask=%s", name),
	})
	if err != nil {
		return cPipelineCh, err
	}
	go func() {
		for event := range tr.ResultChan() {
			taskRun, ok := event.Object.(*v1.TaskRun)
			if !ok {
				logrus.Warn("Unexpected object type received in watch event")
				continue
			}
			switch event.Type {
			case watch.Added, watch.Modified:
				currentTask.GetCurrentTaskState(taskRun.Status, taskRun.Spec.TaskRef.Name)
				current.Task = currentTask
				plog.PodName = taskRun.Status.PodName
				plog.TaskName = current.Task.Name
				logrus.Debugf("Task Name :: %s Status %s.", current.Task.Name, current.Task.Status)
				for _, step := range taskRun.Status.Steps {
					currentStep.GetCurrentStepState(step)
					current.Step = currentStep
					cPipeline.UpdatePipelineStatus(current)
					if current.Step.Status == "Running" {
						break
					}
					logrus.Debugf("Step Name :: %s Status %s.", current.Step.Name, current.Step.Status)
					plog.ContainerName = step.Name
					if _, ok := mpContainer[plog.PodName+plog.ContainerName]; !ok {
						mpContainer[plog.PodName+plog.ContainerName] = true
						logrus.Debugf("pod %s with container %s added", plog.PodName, plog.ContainerName)
						time.Sleep(1 * time.Second)
						go p.WatchPodLog(ctx, plog)
					}
				}
				// PrintTaskPipeline(cPipeline)
				p.WsConn.EmitCIPipelineWatcher(p.Input.EnvironmentId, cPipeline)
				cPipelineCh <- cPipeline
			case watch.Deleted:
				logrus.Debugf("Task %s deleted.", taskRun.Name)
			}
			if !taskRun.Status.CompletionTime.IsZero() {
				currentTask.GetCurrentTaskState(taskRun.Status, taskRun.Spec.TaskRef.Name)
				logrus.Infof("completed task :: %s :: %s", name, currentTask.Status)
				current.Task = currentTask
				for _, step := range taskRun.Status.Steps {
					currentStep.GetCurrentStepState(step)
					current.Step = currentStep
					cPipeline.UpdatePipelineStatus(current)
				}
				p.WsConn.EmitCIPipelineWatcher(p.Input.EnvironmentId, cPipeline)
				cPipelineCh <- cPipeline
				close(cPipelineCh)
				break
			}
		}
	}()
	return cPipelineCh, nil
}

func (p *PipelineController) GetPublishDataCi(ciPipeline *model.CIPipeline) smodel.PublishDataCi {
	return smodel.PublishDataCi{
		Name:      ciPipeline.Runner,
		Namespace: p.Input.Namespace,
		CIRequest: p.Input,
		Pipeline:  ciPipeline,
		CloneEnv:  p.Input.CloneEnv,
	}
}

func PrintTaskPipeline(c *model.CIPipeline) {
	for _, task := range c.Tasks {
		logrus.Debugf("Task ::  %s Status :: %s", task.Name, task.Status)
	}
	PrintStepPipeline(c)
}

func PrintStepPipeline(c *model.CIPipeline) {
	for _, task := range c.Tasks {
		for _, s := range task.Steps {
			logrus.Debugf("Step :: %s :: %s", s.Name, s.Status)
		}
	}
}
