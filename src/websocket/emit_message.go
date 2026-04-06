// Package websocket provides the methods to emit the logs and status in the websocket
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

package websocket

import (
	"encoding/json"
	"errors"
	"sync"

	"github.com/berrybytes/01cloud-tekton-ci/internal/connection"
	"github.com/berrybytes/01cloud-tekton-ci/model"
	"github.com/gorilla/websocket"
	log "github.com/sirupsen/logrus"
	apiv1 "k8s.io/api/core/v1"
)

type Interface interface {
	EmitLogs(id int64, resp string, name, task, stepName string)
	EmitWatcher(id int64, resp map[string]interface{}, name string)
	EmitCIPipelineWatcher(id int64, data *model.CIPipeline)
	EmitEvents(id int64, event *apiv1.Event)
	WriteMessage(id int64, data []byte)
	Destroy()
}

type WsController struct {
	wsConn *websocket.Conn
	mutex  *sync.Mutex
}

// New initialise the WsController with Websocket connection as wsConn and mutex for preventing race condition
// return WsController
func New(id int64) *WsController {
	return &WsController{
		wsConn: connection.WebsocketConn(id),
		mutex:  &sync.Mutex{},
	}

}

// Destroy for closing the Websocket connection
func (controller *WsController) Destroy() {
	connection.CloseWebsocketConn(controller.wsConn)
}

// EmitLogs publishes the logs of realtime to websocket
// this method is specially for ci logs only . it will emit the logs as type ci-logs to ui which
// also includes the steps of workflow and name as well.
func (controller *WsController) EmitLogs(id int64, resp string, name, taskName, stepName string) {
	mp := &map[string]interface{}{
		"type":          "ci-logs",
		"step":          "",
		"task_name":     taskName,
		"step_name":     stepName,
		"data":          resp,
		"workflow_name": name,
	}
	data, err := json.Marshal(mp)
	if err != nil {
		log.Error(err)
		return
	}
	controller.WriteMessage(id, data)
}

// EmitWatcher publishes the building job status to websocket
// It is specific for Watch event as type ci-watcher
func (controller *WsController) EmitWatcher(id int64, resp map[string]interface{}, name string) {
	mp := &map[string]interface{}{
		"type":      "ci-watcher",
		"data":      resp,
		"log_steps": "",
		"name":      name,
	}
	data, err := json.Marshal(mp)
	if err != nil {
		log.Error(err)
		return
	}
	controller.WriteMessage(id, data)
}

func (controller *WsController) EmitCIPipelineWatcher(id int64, data *model.CIPipeline) {
	log.Debugf("Pipeline State  ::%v ", data)
	mp := &map[string]interface{}{
		"type":     "ci-pipeline-watcher",
		"pipeline": data,
		"name":     data.Name,
	}
	dataBytes, err := json.Marshal(mp)
	if err != nil {
		log.Error(err)
		return
	}
	controller.WriteMessage(id, dataBytes)
}

// EmitEvents emits the logs related to activity ie. success or failure etc.
// It is of type activity-logs
func (controller *WsController) EmitEvents(id int64, event *apiv1.Event) {
	eventData, err := ConvertDataToMap(event)
	if err != nil {
		log.Error(err)
		return
	}
	mp := &map[string]interface{}{
		"type":      "activity-logs",
		"data":      eventData,
		"namespace": event.Namespace,
	}
	data, err := json.Marshal(mp)
	if err != nil {
		log.Error(err)
		return
	}
	controller.WriteMessage(id, data)
}

// WriteMessage writes the message body to the established websocket connection.
// mutex is also used to prevent race condition while writing message.
func (controller *WsController) WriteMessage(id int64, data []byte) {
	if controller.mutex != nil {
		controller.mutex.Lock()
		defer controller.mutex.Unlock()
	}

	err := controller.wsConn.WriteMessage(websocket.BinaryMessage, data)
	if err != nil {
		controller.reEstablishConnection(id, data)
		return
	}
}

// reEstablishConnection is responsible for reconnection of websocket if the connection is broken in middle of sending message.
func (controller *WsController) reEstablishConnection(id int64, data []byte) {
	controller.wsConn = connection.WebsocketConn(id)
	err := controller.wsConn.WriteMessage(websocket.BinaryMessage, data)
	if err != nil {
		log.Error(err)
	}
}

func ConvertDataToMap(data interface{}) (map[string]interface{}, error) {
	var res map[string]interface{}
	dataByte, _ := json.Marshal(data)
	if err := json.Unmarshal(dataByte, &res); err != nil {
		return nil, errors.New("can't convert interface{} to map")
	}
	return res, nil
}
