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

package model

import (
	"time"

	store "github.com/berrybytes/01cloud-store"
	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/sirupsen/logrus"

	v1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	"github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type PublishMessage struct {
	Name       string
	Namespace  string
	Status     string
	IsCustomCI bool
	CloneEnv   *smodel.CloneEnvironment
}

type Pipeline struct {
	Input        *smodel.CIRequest
	ClientSet    kubernetes.Interface
	TektonClient *versioned.Clientset
	StoreClient  store.StoreInterface
}

type PieplineLogs struct {
	Name          string
	PodName       string
	TaskName      string
	ContainerName string
	CreatedAt     string
	Status        string
	StepStatus    string
}

type ErrorMessage struct {
	EnvironmentId int       `json:"environment_id"`
	Code          int       `json:"code"`
	Message       string    `json:"message"`
	Source        string    `json:"source"`
	Time          time.Time `json:"time"`
}

type CIPipeline struct {
	Name           string      `json:"name"`
	Namespace      string      `json:"namespace"`
	Runner         string      `json:"runner"`
	Message        string      `json:"message"`
	Tasks          []Task      `json:"tasks"`
	CreationTime   metav1.Time `json:"creation_time"`
	CompletionTime metav1.Time `json:"completion_time"`
	Status         string      `json:"status"`
	Custom         interface{} `json:"custom"`
}

type Task struct {
	Name           string      `json:"name"`
	RunAfter       []string    `json:"run_after"`
	Status         string      `json:"status"`
	CreationTime   metav1.Time `json:"creation_time"`
	CompletionTime metav1.Time `json:"completion_time"`
	Steps          []Step      `json:"steps"`
}

type Step struct {
	Name           string      `json:"name"`
	Status         string      `json:"status"`
	CreationTime   metav1.Time `json:"creation_time"`
	CompletionTime metav1.Time `json:"completion_time"`
}

type CurrentStatus struct {
	Task *Task
	Step *Step
}

func (c *CIPipeline) GetCustomPipeline(pr *v1.PipelineRun, tasks []Task) {
	c.Status = "Pending"
	var startAt, completedAt metav1.Time = metav1.Now(), metav1.Now()
	if pr.Status.StartTime != nil {
		startAt = *pr.Status.StartTime
	}
	for _, con := range pr.Status.Conditions {
		c.Status = con.Reason
	}
	if pr.Status.CompletionTime != nil {
		completedAt = *pr.Status.CompletionTime
	}
	if len(pr.Status.Status.Conditions) > 0 {
		c.Message = pr.Status.Status.Conditions[0].Message
		c.Status = pr.Status.Status.Conditions[0].Reason
	}
	c.Name = pr.Spec.PipelineRef.Name
	c.Namespace = pr.Namespace
	c.CreationTime = startAt
	c.Runner = pr.Name
	c.Tasks = tasks
	c.CompletionTime = completedAt
}

func (c *CIPipeline) UpdatePipeline(pr *v1.PipelineRun) {
	if len(pr.Status.Status.Conditions) > 0 {
		c.Message = pr.Status.Status.Conditions[0].Message
		c.Status = pr.Status.Status.Conditions[0].Reason
		c.CreationTime = pr.CreationTimestamp
		if pr.Status.CompletionTime != nil {
			c.CompletionTime = *pr.Status.CompletionTime
		}
	}
}

func (pipeline *CIPipeline) UpdatePipelineStatus(current CurrentStatus) {
	for i, task := range pipeline.Tasks {
		if task.Name == current.Task.Name {
			for j, step := range task.Steps {
				if step.Name == current.Step.Name {
					pipeline.Tasks[i].Steps[j] = *current.Step
					break
				}
			}
			pipeline.Tasks[i].Status = current.Task.Status
			pipeline.Tasks[i].Name = current.Task.Name
			pipeline.Tasks[i].CompletionTime = current.Task.CompletionTime
			pipeline.Tasks[i].CreationTime = current.Task.CreationTime
			break
		}
	}
}

func (t *Task) GetCurrentTaskState(s v1.TaskRunStatus, name string) {
	if t.Status == "" {
		t.Name = name
		t.CreationTime = metav1.Now()
		t.Status = "Pending"
	}
	for _, condition := range s.Conditions {
		t.Status = condition.Reason
	}
	if s.StartTime != nil {
		t.CreationTime = *s.StartTime
	}
	if s.CompletionTime != nil {
		t.CompletionTime = *s.CompletionTime
	}
	logrus.Debugf("Task Current State :: %v", t)
}

func (s *Step) GetCurrentStepState(cs v1.StepState) {
	s.Name = cs.Name
	switch {
	case cs.Waiting != nil:
		s.Status = "Pending"
	case cs.Running != nil:
		s.CreationTime = metav1.Now()
		s.Status = "Running"
	case cs.Terminated != nil:
		s.Status = getTerminatedReason(cs.Terminated)
		s.CreationTime = cs.Terminated.StartedAt
		s.CompletionTime = cs.Terminated.FinishedAt
	default:
		s.Status = "Unknown"
	}
	logrus.Debugf("Step Current State :: %v", s)
}

func getTerminatedReason(cst *corev1.ContainerStateTerminated) string {
	if cst.Reason == "Completed" {
		return "Succeeded"
	} else {
		return "Failed"
	}
}

func (c *Step) GetStepSlotTime(cst corev1.ContainerState) {
	if cst.Terminated != nil {
		c.CompletionTime = cst.Terminated.FinishedAt
		c.CreationTime = cst.Terminated.StartedAt
	}
}

func IsTimeEmpty(t metav1.Time) bool {
	return t.IsZero()
}
