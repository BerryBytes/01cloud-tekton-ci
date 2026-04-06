// This file is responsible for secret (dockerhub,aws,gcp)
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
	"encoding/json"

	log "github.com/sirupsen/logrus"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateSecret creates the secret file in the namespace which has name same as namespace
// which is git credential and image repository credentials
//
// It return error if any error occurred else null
func (plController *PipelineController) CreateSecret(ctx context.Context) error {
	namespace := plController.Input.Namespace
	mp := map[string]interface{}{
		"auths": map[string]interface{}{
			"index.docker.io": map[string]interface{}{
				"username": plController.Input.ImageRepoUsername,
				"password": plController.Input.ImageRepoPassword,
			},
		},
	}
	bytes, err := json.Marshal(mp)
	if err != nil {
		return err
	}
	secret := &v1.Secret{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Secret",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      plController.Input.Namespace,
			Namespace: plController.Input.Namespace,
		},
		Data: map[string][]byte{
			".dockerconfigjson": bytes,
		},
		Type: "kubernetes.io/dockerconfigjson",
	}
	_, err = plController.ClientSet.CoreV1().Secrets(namespace).Get(ctx, namespace, metav1.GetOptions{})
	if err == nil {
		_ = plController.ClientSet.CoreV1().Secrets(namespace).Delete(ctx, namespace, metav1.DeleteOptions{})
	}
	_, err = plController.ClientSet.CoreV1().Secrets(namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	return nil

}

// DeleteSecret deletes the secret of the namespace.
// It searches for the secret file which has name of namespace and delete it.
func (plController *PipelineController) DeleteSecret(ctx context.Context) error {
	namespace := plController.Input.Namespace
	_, err := plController.ClientSet.CoreV1().Secrets(namespace).Get(ctx, namespace, metav1.GetOptions{})
	if err == nil {
		err := plController.ClientSet.CoreV1().Secrets(namespace).Delete(ctx, namespace, metav1.DeleteOptions{})
		if err != nil {
			log.Errorf("unable to Delete Secret%v", err)
			return err
		}
	}
	return nil
}
