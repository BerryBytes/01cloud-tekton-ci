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
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/berrybytes/01cloud-tekton-ci/model"

	"github.com/sirupsen/logrus"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

// This file is related to pods logs
// WatchPodLog watches the logs pod which are building the job
func (plController *PipelineController) WatchPodLog(ctx context.Context, plog model.PieplineLogs) {
	var req *rest.Request
	count := int64(100)
	if len(plog.PodName) != 0 {
		cname := fmt.Sprintf("step-%s", plog.ContainerName)
		req = plController.ClientSet.CoreV1().Pods(plController.Input.Namespace).GetLogs(plog.PodName, &v1.PodLogOptions{
			Container:  cname,
			Follow:     true,
			Timestamps: true,
			TailLines:  &count,
		})
	}
	baseDir := os.Getenv("CI_LOG_FILE_PATH")
	if baseDir == "" {
		baseDir = "/data/logs/pipeline"
	}
	dirPath := filepath.Join(baseDir, plController.Input.Namespace, plog.Name, plog.TaskName)
	err := os.MkdirAll(dirPath, os.ModePerm)
	if err != nil {
		logrus.Errorf("Unable to create logs directory %v", err)
		return
	}
	podLogs, err := req.Stream(ctx)
	if err != nil {
		time.Sleep(time.Second * 10)
		if strings.Contains(err.Error(), "context canceled") {
			logrus.Info("Exit from context done.")
			return
		}
		plController.WatchPodLog(ctx, plog)
		return
	}
	defer func() { _ = podLogs.Close() }()
	fileName := filepath.Join(dirPath, fmt.Sprintf("%s.log", plog.ContainerName))
	file, err := os.OpenFile(fileName, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		logrus.Error("Error opening file ", err)
		return
	}
	defer func() { _ = file.Close() }()
	for {
		buf := make([]byte, 1024)
		d, err := podLogs.Read(buf)
		if err == io.EOF {
			logrus.Infof("Completed logs for container %s.", plog.ContainerName)
			return
		}
		if err != nil {
			logrus.Error("Error in buffer read ", err)
			return
		}
		if d == 0 {
			continue
		}
		log := string(buf[:d])
		if strings.Contains(log, "Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?") {
			continue
		}
		go plController.WsConn.EmitLogs(plController.Input.EnvironmentId, log, plog.Name, plog.TaskName, plog.ContainerName)
		_, err = file.Write(buf[:d])
		if err != nil {
			logrus.Error("Error writing log to file ", err)
			return
		}
	}
}
