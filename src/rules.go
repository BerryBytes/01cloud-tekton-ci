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

	v1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateRBACRules creates the policy for reading state of pod for default service account of namespace
// and also perform role binding to that particular namespace.
//
// It return error which is null in case of success and err if any error occurred
func (wfController *PipelineController) CreateRBACRules(ctx context.Context, namespace string) error {
	policyRules := []v1.PolicyRule{
		{
			Verbs:         []string{"get", "watch", "patch", "delete", "list"},
			APIGroups:     []string{""},
			Resources:     []string{"pods"},
			ResourceNames: []string{},
		}, {
			Verbs:         []string{"get", "watch"},
			APIGroups:     []string{""},
			Resources:     []string{"pods/log"},
			ResourceNames: []string{},
		},
	}
	_, err := wfController.ClientSet.RbacV1().Roles(namespace).Create(ctx, &v1.Role{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Role",
			APIVersion: "rbac.authorization.k8s.io/v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workflow-role",
			Namespace: namespace,
		},
		Rules: policyRules,
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	_, err = wfController.ClientSet.RbacV1().RoleBindings(namespace).Create(ctx, &v1.RoleBinding{
		TypeMeta: metav1.TypeMeta{
			Kind:       "RoleBinding",
			APIVersion: "rbac.authorization.k8s.io/v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workflow-role-binding",
			Namespace: namespace,
		},
		Subjects: []v1.Subject{
			{Kind: "ServiceAccount",
				Namespace: namespace,
				Name:      "default"},
		},
		RoleRef: v1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "Role",
			Name:     "workflow-role",
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	return nil
}
