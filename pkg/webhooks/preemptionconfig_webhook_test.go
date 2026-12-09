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
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"k8s.io/apimachinery/pkg/util/validation/field"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	utiltestingalpha "sigs.k8s.io/kueue/pkg/util/testing/v1alpha1"
)

func TestValidatePreemptionConfig(t *testing.T) {
	excludeScopePath := field.NewPath("spec", "rules").Index(0).Child("candidateSelectors").Index(0).Child("excludeScope")

	testCases := map[string]struct {
		preemptionConfig *kueuealpha.PreemptionConfig
		wantErr          field.ErrorList
	}{
		"no rules": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").Obj(),
		},
		"rule without candidate selectors": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always).
				Obj(),
		},
		"no excludeScope": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinLocalQueue).Obj()).
				Obj(),
		},
		"scope WithinClusterQueue with excludeScope WithinLocalQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinClusterQueue).
						ExcludeScope(kueuealpha.WithinLocalQueue).Obj()).
				Obj(),
		},
		"scope WithinParentCohort with excludeScope WithinLocalQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinParentCohort).
						ExcludeScope(kueuealpha.WithinLocalQueue).Obj()).
				Obj(),
		},
		"scope WithinParentCohort with excludeScope WithinClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinParentCohort).
						ExcludeScope(kueuealpha.WithinClusterQueue).Obj()).
				Obj(),
		},
		"scope WithinCohortTree with excludeScope WithinLocalQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinCohortTree).
						ExcludeScope(kueuealpha.WithinLocalQueue).Obj()).
				Obj(),
		},
		"scope WithinCohortTree with excludeScope WithinClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinCohortTree).
						ExcludeScope(kueuealpha.WithinClusterQueue).Obj()).
				Obj(),
		},
		"scope WithinCohortTree with excludeScope WithinParentCohort": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinCohortTree).
						ExcludeScope(kueuealpha.WithinParentCohort).Obj()).
				Obj(),
		},
		"scope AnyClusterQueue with excludeScope WithinLocalQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.AnyClusterQueue).
						ExcludeScope(kueuealpha.WithinLocalQueue).Obj()).
				Obj(),
		},
		"scope AnyClusterQueue with excludeScope WithinClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.AnyClusterQueue).
						ExcludeScope(kueuealpha.WithinClusterQueue).Obj()).
				Obj(),
		},
		"scope AnyClusterQueue with excludeScope WithinParentCohort": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.AnyClusterQueue).
						ExcludeScope(kueuealpha.WithinParentCohort).Obj()).
				Obj(),
		},
		"scope AnyClusterQueue with excludeScope WithinCohortTree": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.AnyClusterQueue).
						ExcludeScope(kueuealpha.WithinCohortTree).Obj()).
				Obj(),
		},
		"scope WithinLocalQueue with excludeScope WithinLocalQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinLocalQueue).
						ExcludeScope(kueuealpha.WithinLocalQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinLocalQueue, `must be strictly narrower than scope "WithinLocalQueue"`),
			},
		},
		"scope WithinLocalQueue with excludeScope WithinClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinLocalQueue).
						ExcludeScope(kueuealpha.WithinClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinClusterQueue, `must be strictly narrower than scope "WithinLocalQueue"`),
			},
		},
		"scope WithinLocalQueue with excludeScope WithinParentCohort": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinLocalQueue).
						ExcludeScope(kueuealpha.WithinParentCohort).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinParentCohort, `must be strictly narrower than scope "WithinLocalQueue"`),
			},
		},
		"scope WithinLocalQueue with excludeScope WithinCohortTree": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinLocalQueue).
						ExcludeScope(kueuealpha.WithinCohortTree).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinCohortTree, `must be strictly narrower than scope "WithinLocalQueue"`),
			},
		},
		"scope WithinClusterQueue with excludeScope WithinClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinClusterQueue).
						ExcludeScope(kueuealpha.WithinClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinClusterQueue, `must be strictly narrower than scope "WithinClusterQueue"`),
			},
		},
		"scope WithinClusterQueue with excludeScope WithinParentCohort": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinClusterQueue).
						ExcludeScope(kueuealpha.WithinParentCohort).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinParentCohort, `must be strictly narrower than scope "WithinClusterQueue"`),
			},
		},
		"scope WithinClusterQueue with excludeScope WithinCohortTree": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinClusterQueue).
						ExcludeScope(kueuealpha.WithinCohortTree).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinCohortTree, `must be strictly narrower than scope "WithinClusterQueue"`),
			},
		},
		"scope WithinParentCohort with excludeScope WithinParentCohort": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinParentCohort).
						ExcludeScope(kueuealpha.WithinParentCohort).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinParentCohort, `must be strictly narrower than scope "WithinParentCohort"`),
			},
		},
		"scope WithinParentCohort with excludeScope WithinCohortTree": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinParentCohort).
						ExcludeScope(kueuealpha.WithinCohortTree).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinCohortTree, `must be strictly narrower than scope "WithinParentCohort"`),
			},
		},
		"scope WithinCohortTree with excludeScope WithinCohortTree": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinCohortTree).
						ExcludeScope(kueuealpha.WithinCohortTree).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.WithinCohortTree, `must be strictly narrower than scope "WithinCohortTree"`),
			},
		},
		"scope WithinLocalQueue with excludeScope AnyClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinLocalQueue).
						ExcludeScope(kueuealpha.AnyClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.AnyClusterQueue, "must not be AnyClusterQueue"),
			},
		},
		"scope WithinClusterQueue with excludeScope AnyClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinClusterQueue).
						ExcludeScope(kueuealpha.AnyClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.AnyClusterQueue, "must not be AnyClusterQueue"),
			},
		},
		"scope WithinParentCohort with excludeScope AnyClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinParentCohort).
						ExcludeScope(kueuealpha.AnyClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.AnyClusterQueue, "must not be AnyClusterQueue"),
			},
		},
		"scope WithinCohortTree with excludeScope AnyClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinCohortTree).
						ExcludeScope(kueuealpha.AnyClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.AnyClusterQueue, "must not be AnyClusterQueue"),
			},
		},
		"scope AnyClusterQueue with excludeScope AnyClusterQueue": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("rule", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.AnyClusterQueue).
						ExcludeScope(kueuealpha.AnyClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(excludeScopePath, kueuealpha.AnyClusterQueue, "must not be AnyClusterQueue"),
			},
		},
		"invalid excludeScope in several rules and candidate selectors": {
			preemptionConfig: utiltestingalpha.MakePreemptionConfig("config").
				Rule("first", kueuealpha.Always,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinCohortTree).
						ExcludeScope(kueuealpha.WithinClusterQueue).Obj(),
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinClusterQueue).
						ExcludeScope(kueuealpha.WithinCohortTree).Obj()).
				Rule("second", kueuealpha.InsufficientQuota,
					utiltestingalpha.MakeCandidateSelector(kueuealpha.WithinParentCohort).
						ExcludeScope(kueuealpha.AnyClusterQueue).Obj()).
				Obj(),
			wantErr: field.ErrorList{
				field.Invalid(
					field.NewPath("spec", "rules").Index(0).Child("candidateSelectors").Index(1).Child("excludeScope"),
					kueuealpha.WithinCohortTree, `must be strictly narrower than scope "WithinClusterQueue"`),
				field.Invalid(
					field.NewPath("spec", "rules").Index(1).Child("candidateSelectors").Index(0).Child("excludeScope"),
					kueuealpha.AnyClusterQueue, "must not be AnyClusterQueue"),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			gotErr := validatePreemptionConfig(tc.preemptionConfig)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("validatePreemptionConfig() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
