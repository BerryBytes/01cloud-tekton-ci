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

package helper

import (
	"encoding/json"
	"errors"

	smodel "github.com/berrybytes/01cloud-store/model"
	"github.com/sirupsen/logrus"
)

type CiSteps struct {
	Name    string
	Command string
}

func GetCIRequest(data interface{}) *smodel.CIRequest {
	ciRequest := smodel.CIRequest{}
	dataByte := data.([]byte)
	err := json.Unmarshal(dataByte, &ciRequest)
	if err != nil {
		logrus.Error(err)
	}
	return &ciRequest
}

func GetCiSteps(v interface{}) ([]CiSteps, error) {
	res := []CiSteps{}
	if v != nil {
		bytes, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		err = json.Unmarshal(bytes, &res)
		if err != nil {
			return nil, err
		}
		return res, nil
	}
	return nil, errors.New("no custom ci steps")
}
