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

	log "github.com/sirupsen/logrus"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateResource creates the pvc resource in the namespace which has name same as namespace

// It return error if any error occurred else null
func (plController *PipelineController) CreateResource(ctx context.Context) error {
	namespace := plController.Input.Namespace
	_, err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, "workspace", metav1.GetOptions{})
	if err != nil {
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "workspace"},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{
					v1.ReadWriteOnce,
				},
				Resources: v1.VolumeResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceStorage: resource.MustParse(fmt.Sprintf("%d%s", 500, "Mi")),
					},
				},
			},
		}
		_, err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
		if err != nil {
			return err
		}
		return nil
	}
	return nil
}

// DeleteResource deletes the pvc of the namespace.
// It searches for the pvc resource which has name of namespace and delete it.
func (plController *PipelineController) DeleteResource(ctx context.Context) error {
	namespace := plController.Input.Namespace
	_, err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, namespace, metav1.GetOptions{})
	if err == nil {
		err := plController.ClientSet.CoreV1().PersistentVolumeClaims(namespace).Delete(ctx, namespace, metav1.DeleteOptions{})
		if err != nil {
			log.Errorf("unable to Delete PVC%v", err)
			return err
		}
	}
	return nil
}
