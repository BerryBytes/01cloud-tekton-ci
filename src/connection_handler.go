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

// Package connection_handler handles the ci build job functions
package connection_handler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	store "github.com/berrybytes/01cloud-store"
	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/berrybytes/01cloud-tekton-ci/model"
	message_helper "github.com/berrybytes/01cloud-tekton-ci/src/helper/message"
	"github.com/berrybytes/01cloud-tekton-ci/src/helper/tekton"

	ws "github.com/berrybytes/01cloud-tekton-ci/src/websocket"

	log "github.com/sirupsen/logrus"
	"github.com/tektoncd/pipeline/pkg/client/clientset/versioned"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Interface exposed the CreatePipeline method which is accessed by  PipelineController
// Creating Interface will help to mock this method while while writing unit test.
type PipelineCcontrollerInterface interface {
	CreatePipeline() error
	StopPipeline() error
}

// PipelineController holds the
// CIRequest for input variables passed from api,
// ClientSet for kubernetes connection ,
// TektonClient for Tekton connection,
// StoreClient for Firestore/Mongodb connection,
// wsConn for Websocket connection,
type PipelineController struct {
	model.Pipeline
	WsConn        ws.Interface
	MessageBroker *message_helper.Queue
}

// New will initialize all required variables in PipelineController
// returns Controller and error
func New(input *smodel.CIRequest) (PipelineCcontrollerInterface, error) {
	pl := new(PipelineController)
	pl.Input = input
	pl.WsConn = ws.New(input.EnvironmentId)
	pl.MessageBroker = message_helper.NewQueue()
	pl.StoreClient = store.NewStore()
	err := pl.GetConfig()
	if err != nil {
		pl.SendErrorMessage(ERROR_CREATING_CLIENT, err.Error())
	}
	log.Info("pipeline client initialzed...")
	return pl, err
}

// GetConfig create the kubernetes connection and firestore connection and return the clients
func (plController *PipelineController) GetConfig() error {
	// connecting the cluster
	config, clientSet, err := plController.InitCluster()
	if err != nil {
		return err
	}
	tektonClient, err := versioned.NewForConfig(config)
	if err != nil {
		log.Error("error creating tekton client ::", err)
		return err
	}
	plController.ClientSet = clientSet
	plController.TektonClient = tektonClient
	return nil
}

// CreatePipeline create the pipeline for the ci build job
// returns the error which have success or failure message
func (plController *PipelineController) CreatePipeline() error {
	err := plController.CheckTektonOperator()
	if err != nil {
		plController.SendErrorMessage(ERROR_OPERATOR, err.Error())
		return err
	}
	time.Sleep(5 * time.Second)
	// creating the context
	tkn := tekton.NewTektonCrd(plController.Pipeline)
	globalCtx, globalCancel := context.WithCancel(context.Background())
	// destroying all connection at the end
	defer globalCancel()
	defer plController.WsConn.Destroy()
	namespace := plController.Input.Namespace
	err = plController.CreateNamespace(globalCtx, namespace)
	if err != nil {
		plController.SendErrorMessage(ERROR_CREATING_NAMESPACE, err.Error())
		err = plController.StoreClient.CIMetric().UpdateMetrics(namespace, model.Unstable)
		if err != nil {
			log.Error("Error while updating metrics ::", err)
		}
		return err
	}
	plController.SendMessage(nil, true, "CI Pipeline Build Started", plController.Input.Namespace, "")
	pipeline, err := tkn.CreateCIPipeline(globalCtx)
	if err != nil {
		log.Error("error occur on create pipeline :: ", err)
		plController.SendErrorMessage(ERROR_CREATING_PIPELINE, err.Error())
		_ = plController.StoreClient.CIMetric().UpdateMetrics(namespace, model.Unstable)
		return err
	}
	log.Infof("Created %s pipeline on %s namespace.", pipeline.Name, pipeline.Namespace)
	defer func(ctx context.Context, name string) {
		err = tkn.DeleteCIPipeline(ctx, name)
		if err != nil {
			log.Warnf("Unable to delete %s ", name)
		}
	}(globalCtx, pipeline.Runner)
	//defer plController.CleanUp(tkn, pipeline.Runner)
	err = plController.MessageBroker.GetQueue().Publish("build-workflow-status", model.PublishMessage{
		Name:      pipeline.Name,
		Namespace: plController.Input.Namespace,
		CloneEnv:  plController.Input.CloneEnv,
		Status:    "Pending",
	})
	if err != nil {
		return err
	}
	plController.WsConn.EmitCIPipelineWatcher(plController.Input.EnvironmentId, pipeline)
	pipelineData := tekton.NewCIStorePipeline(plController.Input, pipeline, "Running")
	pipelineData.Pipeline = pipeline
	err = plController.StoreClient.CIWOrkflow().StoreWorkflow(pipelineData)
	if err != nil {
		log.Error("unable to store pipeline :: ", err)
	}
	err = plController.PipelineWatcher(globalCtx, pipeline)
	if err != nil {
		plController.SendErrorMessage(ERROR_RUNNING_WORKFLOW, err.Error())
		time.Sleep(time.Minute)
		return err
	}
	//Success Case
	plController.SendErrorMessage(SUCCESS, "")
	log.Infof("Successfully pipeline %s completed.", pipeline.Name)
	return nil
}

func (plController *PipelineController) CleanUp(ctx context.Context, tekton tekton.TektonInterface, name string) {
	err := tekton.DeleteCIPipeline(ctx, name)
	if err != nil {
		plController.SendErrorMessage(ERROR_DELETING_PIPELINE, err.Error())
	}
	err = plController.DeleteNamespace(ctx, plController.Input.Namespace)
	if err != nil {
		plController.SendErrorMessage(ERROR_DELETING_NAMESPACE, err.Error())
	}
	log.Infof("Terminating %s namespace.", plController.Input.Namespace)
	time.Sleep(10 * time.Second)
	log.Infof("Terminated %s namespace.", plController.Input.Namespace)
}

// StopPipeline stop the pipeline for the ci build job
// returns the error which have nil or error
func (plController *PipelineController) StopPipeline() error {
	ctx, globalCancel := context.WithCancel(context.Background())
	defer globalCancel()
	tkn := tekton.NewTektonCrd(plController.Pipeline)
	pipeline, err := tkn.StopCIPipeline(ctx)
	if err != nil {
		plController.SendErrorMessage(ERROR_STOPPING_PIPELINE, err.Error())
		log.Error("error occur on stop pipeline :: ", err)
		return err
	}
	time.Sleep(5 * time.Second)
	plController.SendMessage(nil, true, "CI Pipeline Build Cancelled", plController.Input.Namespace, "")
	log.Infof("Successfully pipeline %s stopped.", pipeline.Name)
	return nil
}

// SendMessage sends the message as Event for ui to show in activity  form websocket.
// Also store in firestore as well
func (plController *PipelineController) SendMessage(err error, success bool, message, namespace string, releaseId string) {
	tp := ""
	if success {
		tp = "Normal"
	} else {
		tp = "Error"
	}

	event := &v1.Event{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:              releaseId,
			Namespace:         strings.Replace(namespace, "-ci", "", 1),
			CreationTimestamp: metav1.Time{Time: time.Now()},
		},
		InvolvedObject: v1.ObjectReference{},
		Message:        message,
		Source:         v1.EventSource{},
		FirstTimestamp: metav1.Time{Time: time.Now()},
		LastTimestamp:  metav1.Time{Time: time.Now()},
		Type:           tp,
		EventTime:      metav1.MicroTime{},
	}

	go func(event *v1.Event) {
		err = store.NewStore().Event().StoreEventData(event)
		if err != nil {
			log.Error("unable to store pipeline event :: ", err)
		}
	}(event)

	go plController.WsConn.EmitEvents(plController.Input.EnvironmentId, event)
	log.Info(message)
}

func (plController *PipelineController) CheckTektonOperator() error {
	gvk := schema.GroupVersionKind{
		Group:   "tekton.dev",
		Version: "v1",
		Kind:    "Pipeline",
	}
	_, err := plController.ClientSet.Discovery().ServerResourcesForGroupVersion(gvk.GroupVersion().String())
	if err != nil {
		return errors.New("tekton pipeline resource not installed. ")
	}
	return err

}

func GetWorkflow(data interface{}) smodel.WorkflowMetadata {
	jsonbody, _ := json.Marshal(data)
	meta := smodel.WorkflowMetadata{}
	if err := json.Unmarshal(jsonbody, &meta); err != nil {
		log.Error(err)
	}
	return meta
}
