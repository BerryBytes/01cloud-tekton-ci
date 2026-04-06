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

// Package main provides the main starting function of project 01cloud ci
package main

// Importing the Libraries
import (
	"os"

	connection_handler "github.com/berrybytes/01cloud-tekton-ci/src"
	"github.com/berrybytes/01cloud-tekton-ci/src/helper"
	message_helper "github.com/berrybytes/01cloud-tekton-ci/src/helper/message"
	"github.com/joho/godotenv"
	log "github.com/sirupsen/logrus"

	_ "net/http/pprof"
)

// main function for starting the 01cloud tekton ci server
func main() {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error getting env, not comming through %v", err)
	}
	log.Info("successfully loaded env variables.")
	logLevel := log.InfoLevel
	if os.Getenv("DEBUG") == "true" {
		logLevel = log.DebugLevel
	}
	log.SetFormatter(&log.JSONFormatter{})
	log.SetLevel(logLevel)
	messageBroker := message_helper.NewQueue().GetQueue()
	// creating a channel to start listening from pub/sub with multiple topics and also start api server
	ch := make(chan bool)
	log.Info("BuildWorkflow routine starting")
	functionList := map[string]func(interface{}) error{
		"build-workflow": func(i interface{}) error {
			plController, _ := connection_handler.New(helper.GetCIRequest(i))
			return plController.CreatePipeline()
		},
		"stop-workflow": func(i interface{}) error {
			plController, _ := connection_handler.New(helper.GetCIRequest(i))
			return plController.StopPipeline()
		},
	}
	for name, function := range functionList {
		go messageBroker.Subscribe(name, function)
	}
	<-ch
}
