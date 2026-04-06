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

	"github.com/sirupsen/logrus"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateNamespace creates the namespace for running the job of ci,
// each user build are run under their own namespace.
// Namespace is decided from the api layer and passed in CIRequest.
func (plController *PipelineController) CreateNamespace(ctx context.Context, namespace string) error {
	_, err := plController.ClientSet.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if err != nil {
		nsSpec := &apiv1.Namespace{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: namespace, Labels: map[string]string{
			"environment": "non-template",
		}}}
		_, err := plController.ClientSet.CoreV1().Namespaces().Create(ctx, nsSpec, metav1.CreateOptions{})
		if err != nil {
			return err
		}
		err = plController.CreateRBACRules(ctx, namespace)
		if err != nil {
			return err
		}
		return nil
	}
	return nil
}

// DeleteNamespace is method for deleting namespace
func (plController *PipelineController) DeleteNamespace(ctx context.Context, namespace string) error {
	_, err := plController.ClientSet.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if err == nil {
		err := plController.ClientSet.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
		if err != nil {
			logrus.Debugf("unable to Delete namespace%v", err)
			return err
		}
		return nil
	}
	return err
}
