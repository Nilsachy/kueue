/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package webhooks

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
)

// preemptionQueueScopeWidths orders scopes from narrowest to widest.
var preemptionQueueScopeWidths = map[kueuealpha.PreemptionConfigPreemptionQueueScope]int{
	kueuealpha.WithinLocalQueue:   0,
	kueuealpha.WithinClusterQueue: 1,
	kueuealpha.WithinParentCohort: 2,
	kueuealpha.WithinCohortTree:   3,
	kueuealpha.AnyClusterQueue:    4,
}

type PreemptionConfigWebhook struct{}

func setupWebhookForPreemptionConfig(mgr ctrl.Manager, roleTracker *roletracker.RoleTracker) error {
	return ctrl.NewWebhookManagedBy(mgr, &kueuealpha.PreemptionConfig{}).
		WithValidator(&PreemptionConfigWebhook{}).
		WithLogConstructor(roletracker.WebhookLogConstructor(roleTracker)).
		Complete()
}

//+kubebuilder:webhook:path=/validate-kueue-x-k8s-io-v1alpha1-preemptionconfig,mutating=false,failurePolicy=fail,sideEffects=None,groups=kueue.x-k8s.io,resources=preemptionconfigs,verbs=create;update,versions=v1alpha1,name=vpreemptionconfig.kb.io,admissionReviewVersions=v1

var _ admission.Validator[*kueuealpha.PreemptionConfig] = &PreemptionConfigWebhook{}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type
func (w *PreemptionConfigWebhook) ValidateCreate(ctx context.Context, preemptionConfig *kueuealpha.PreemptionConfig) (admission.Warnings, error) {
	log := ctrl.LoggerFrom(ctx).WithName("preemptionconfig-webhook")
	log.V(5).Info("Validating PreemptionConfig create")
	return nil, validatePreemptionConfig(preemptionConfig).ToAggregate()
}

// ValidateUpdate implements webhook.CustomValidator so a webhook will be registered for the type
func (w *PreemptionConfigWebhook) ValidateUpdate(ctx context.Context, _, preemptionConfig *kueuealpha.PreemptionConfig) (admission.Warnings, error) {
	log := ctrl.LoggerFrom(ctx).WithName("preemptionconfig-webhook")
	log.V(5).Info("Validating PreemptionConfig update")
	return nil, validatePreemptionConfig(preemptionConfig).ToAggregate()
}

// ValidateDelete implements webhook.CustomValidator so a webhook will be registered for the type
func (w *PreemptionConfigWebhook) ValidateDelete(_ context.Context, _ *kueuealpha.PreemptionConfig) (admission.Warnings, error) {
	return nil, nil
}

func validatePreemptionConfig(preemptionConfig *kueuealpha.PreemptionConfig) field.ErrorList {
	var allErrs field.ErrorList
	rulesPath := field.NewPath("spec", "rules")
	for ruleIndex := range preemptionConfig.Spec.Rules {
		rule := &preemptionConfig.Spec.Rules[ruleIndex]
		selectorsPath := rulesPath.Index(ruleIndex).Child("candidateSelectors")
		for selectorIndex := range rule.CandidateSelectors {
			allErrs = append(allErrs, validateExcludeScope(&rule.CandidateSelectors[selectorIndex], selectorsPath.Index(selectorIndex))...)
		}
	}
	return allErrs
}

// validateExcludeScope checks that excludeScope is narrower than scope and is not AnyClusterQueue.
func validateExcludeScope(selector *kueuealpha.PreemptionConfigPreemptionCandidateSelector, selectorPath *field.Path) field.ErrorList {
	if selector.ExcludeScope == nil {
		return nil
	}
	excludeScope := *selector.ExcludeScope
	excludeScopePath := selectorPath.Child("excludeScope")
	if excludeScope == kueuealpha.AnyClusterQueue {
		return field.ErrorList{field.Invalid(excludeScopePath, excludeScope, "must not be AnyClusterQueue")}
	}
	scopeWidth, isKnownScope := preemptionQueueScopeWidths[selector.Scope]
	excludeScopeWidth, isKnownExcludeScope := preemptionQueueScopeWidths[excludeScope]
	if !isKnownScope || !isKnownExcludeScope {
		// The CRD enum already rejects unknown values.
		return nil
	}
	if excludeScopeWidth >= scopeWidth {
		return field.ErrorList{field.Invalid(excludeScopePath, excludeScope, fmt.Sprintf("must be strictly narrower than scope %q", selector.Scope))}
	}
	return nil
}
