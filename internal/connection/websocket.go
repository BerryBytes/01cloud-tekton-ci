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
//
// Package connection
package connection

import (
	"fmt"
	"os"
	"time"

	"github.com/gorilla/websocket"
	log "github.com/sirupsen/logrus"
)

// WebsocketConn creates websocket connection with the server url provide at env API_SERVER.
// websocket by default connect with ws-server with room= env-{{environment id}}.
// It returns the connection object and any mutex ( mutex is for preventing race condition while writing to websocket).
func WebsocketConn(envId int64) *websocket.Conn {
	url := os.Getenv("API_SERVER") + "/ws-server?room=env-" + fmt.Sprintf("%d", envId) + "&token=" + os.Getenv("API_SECRET")
	log.Infof("connecting to %s", url)
	var c *websocket.Conn
	var err error
	// Output: Retry for 3 times if failed
	for i := 1; i <= 3; i++ {
		c, _, err = websocket.DefaultDialer.Dial(url, nil)
		if err != nil {
			if i == 3 {
				log.Fatalf("Error in Websocket connection \n err ====> %v", err)
			}
			log.Infof("Retrying Websocket connection = %v", i)
			time.Sleep(3 * time.Second)
		} else {
			break
		}
	}
	log.Info("WebSocket Opened")
	return c
}

// CloseWebsocketConn closes the websocket connection
func CloseWebsocketConn(conn *websocket.Conn) {
	err := conn.Close()
	if err != nil {
		log.Error(err)
		return
	}
	log.Info("Websocket Connection Closed")
}
