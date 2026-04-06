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

package message

import (
	"os"
)

type Queue struct{}

func NewQueue() *Queue {
	return &Queue{}
}

type QueueInterface interface {
	GetQueue() QueueDefInterface
}
type QueueDefInterface interface {
	Subscribe(topicName string, function func(interface{}) error)
	Publish(topic string, req interface{}) error
}

func isPubsub() bool {
	return os.Getenv("MESSAGE_TYPE") == "" || os.Getenv("MESSAGE_TYPE") == "pubsub"
}
func isRabbitmq() bool {
	return os.Getenv("MESSAGE_TYPE") == "rabbitmq"
}

func (c *Queue) GetQueue() QueueDefInterface {
	if isPubsub() {
		return NewPubsubRoutine()
	}
	if isRabbitmq() {
		return NewRabbitmqRoutine()
	}
	return nil
}
