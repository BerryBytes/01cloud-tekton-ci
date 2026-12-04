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

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"

	"cloud.google.com/go/pubsub" //nolint:staticcheck // SA1019: migration to pubsub/v2 tracked separately
	"gopkg.in/yaml.v2"

	store "github.com/berrybytes/01cloud-store"
	smodel "github.com/berrybytes/01cloud-store/model"
	connection_handler "github.com/berrybytes/01cloud-tekton-ci/src"
	"github.com/berrybytes/01cloud-tekton-ci/src/helper"
	"github.com/berrybytes/01cloud-tekton-ci/src/helper/message"

	"github.com/joho/godotenv"
	"github.com/sirupsen/logrus"
)

func main() {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error getting env, not comming through %v", err)
	}
	logrus.Info("successfully loaded env variables.")
	// GetLatestCIPipeline("application", "ci-pipeline-runxf4mq")
	// return
	// getOneByOneManifest("./data.sample/multiple-manifest.yaml")
	// return
	// input, err := NewCIInput("default.json")
	input, err := NewCIInput("cusomcirequest.json")
	if err != nil {
		logrus.Error("Error in publish message ::", err)
	}
	logrus.Info("New Input :: ", input)
	messageBroker := message.NewQueue().GetQueue()
	err = messageBroker.Publish("build-workflow", input)
	if err != nil {
		logrus.Error("Error in publish message ::", err)
	}
	sts, err := helper.GetCiSteps(input.CISteps)
	fmt.Println(sts, err)
}

func Create(topicID string) (*pubsub.Topic, error) {
	projectID := os.Getenv("GCLOUD_PROJECCT")
	if projectID == "" {
		projectID = "sugam-320704"
	}
	ctx := context.Background()
	client, err := pubsub.NewClient(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("pubsub.NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()
	tc := client.Topic(topicID)
	fmt.Println("Topice ::", tc)
	ok, err := tc.Exists(ctx)
	fmt.Println(ok)
	if err != nil {
		fmt.Println("error ", err)
	}
	if ok {
		return tc, nil
	}
	t, err := client.CreateTopic(ctx, topicID)
	if err != nil {
		return nil, fmt.Errorf("CreateTopic: %v", err)
	}
	fmt.Printf("Topic created: %v\n", t)
	return t, nil
}

type CiSteps struct {
	Name    string
	Command string
}

func GetSteps() []map[string]interface{} {
	return []map[string]interface{}{
		{
			"name":    "dir",
			"command": "ls",
		},
		{
			"name":    "testcase",
			"command": "go test -cover ./...",
		},
		{
			"name":    "current",
			"command": "pwd",
		},
	}
}

func GetCiSteps(v interface{}) (*[]CiSteps, error) {
	res := &[]CiSteps{}
	bytes, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(bytes, res)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func NewCIInput(name string) (*smodel.CIRequest, error) {
	basePath := "/media/sugam/8E5AAD495AAD2EC11/workspace/src/github.com/berrybyte/01cloud-tekton-ci/data"
	filePath := fmt.Sprintf("%s/%s", basePath, name)
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	input := &smodel.CIRequest{}
	err = json.Unmarshal(data, input)
	if err != nil {
		return nil, err
	}
	mp := map[string]interface{}{
		"username": "babulal",
	}
	ciVariablesBytes, _ := json.Marshal(mp)

	input.RunScript = string(ciVariablesBytes)
	return input, nil
}

func ReadDockerFile() string {
	bytes, err := os.ReadFile("../Dockerfile")
	if err != nil {
		fmt.Println(err)
	}
	fmt.Println(string(bytes))
	return string(bytes)
}

func GetLatestCIPipeline(namespace string, name string) {
	sClient := store.NewStore()
	status, err := sClient.CIWOrkflow().GetLatestWorkflow(namespace)
	if err != nil {
		logrus.Error("Store in publish message ::", err)
	}
	fmt.Println(status.Pipeline)
}

func GetCIPipeline(name string) {
	sClient := store.NewStore()
	data, _ := sClient.CIWOrkflow().GetWorkflow(name)
	meta := connection_handler.GetWorkflow(data)
	fmt.Println(meta.Pipeline)
}

func GetOneByOneManifest(fileName string) {
	data, err := os.ReadFile(fileName)
	if err != nil {
		log.Fatalf("Error reading file %s: %v", fileName, err)
	}

	// Split the contents into separate YAML documents
	manifests := splitYAMLDocuments(data)

	// Process each manifest
	for i, manifest := range manifests {
		var parsedManifest map[string]interface{}
		if err := yaml.Unmarshal(manifest, &parsedManifest); err != nil {
			log.Printf("Error parsing manifest %d: %v", i+1, err)
			continue
		}

		// Process the parsed manifest as needed
		fmt.Printf("Parsed Manifest %d:\n", i+1)
		fmt.Println(parsedManifest)
		fmt.Println("------")
	}
}

// splitYAMLDocuments splits a multi-document YAML file into individual documents
func splitYAMLDocuments(data []byte) [][]byte {
	var manifests [][]byte
	scanner := bufio.NewScanner(bytes.NewReader(data))
	var currentDocument []string

	for scanner.Scan() {
		line := scanner.Text()

		// Detect start of a new YAML document
		if strings.HasPrefix(line, "---") {
			if len(currentDocument) > 0 {
				manifests = append(manifests, []byte(strings.Join(currentDocument, "\n")))
				currentDocument = nil
			}
		}

		currentDocument = append(currentDocument, line)
	}

	// Append the last document
	if len(currentDocument) > 0 {
		manifests = append(manifests, []byte(strings.Join(currentDocument, "\n")))
	}

	return manifests
}
