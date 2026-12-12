package app

import (
	"sort"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
)

// Uninstall plan warning codes (C-122).
const (
	// UninstallWarningVolumesKept marks the fact that an uninstall keeps the
	// volumes and their content (C-39, C-122).
	UninstallWarningVolumesKept = "volumes-kept"
	// UninstallWarningBlocked marks an uninstall the reconciler currently
	// holds; the preview still names what would be removed once it proceeds.
	UninstallWarningBlocked = "blocked"
)

// ObservedEndpoint is one endpoint object as the uninstall preview sees it: the
// instance it exposes and whether KOS holds an attribution marker on it (C-02).
type ObservedEndpoint struct {
	// Ref identifies the object.
	Ref v1beta1.ObjectRef
	// TargetApp is the application the endpoint exposes (C-43).
	TargetApp string
	// Attributed reports that a KOS attribution marker is present, so KOS
	// manages the object and the uninstall removes it.
	Attributed bool
}

// UnmanagedResource is one object an uninstall leaves untouched because KOS
// does not manage it (C-122).
type UnmanagedResource struct {
	// Object identifies the object.
	Object v1beta1.ObjectRef `json:"object"`
	// Reason explains why the uninstall does not modify it.
	Reason string `json:"reason"`
}

// UninstallPlan is the itemized preview of an uninstall (C-122): what the
// uninstall removes, what it keeps and what it does not touch. It is computed
// without writing anything; the confirmation is the application delete, and its
// If-Match version is what makes the plan stale after a concurrent change.
type UninstallPlan struct {
	// Application identifies the instance the plan is about.
	Application v1beta1.ObjectRef `json:"application"`
	// ResourceVersion is the version of the object the plan judged. A
	// confirmation that names another version is stale and is refused (C-05).
	ResourceVersion string `json:"resourceVersion,omitempty"`
	// Workloads are the managed objects the uninstall removes.
	Workloads []v1beta1.ObjectRef `json:"workloads"`
	// Adopted are the entry points KOS took over and the uninstall removes
	// (C-43).
	Adopted []v1beta1.ObjectRef `json:"adopted"`
	// Volumes are the volume objects the uninstall keeps; their content and
	// their ownership do not change (C-39).
	Volumes []v1beta1.ObjectRef `json:"volumes"`
	// Untouched are the resources KOS does not manage and the uninstall does
	// not modify (C-122).
	Untouched []UnmanagedResource `json:"untouched"`
	// Blocked lists the objects that currently hold the uninstall (C-33).
	Blocked []v1beta1.ObjectRef `json:"blocked,omitempty"`
	// Warnings are the conditions that do not refuse the uninstall.
	Warnings []PlanWarning `json:"warnings,omitempty"`
}

// PlanUninstall builds the itemized uninstall preview of one instance (C-122).
// It reads the instance's own status and the endpoints found in its namespace;
// it writes nothing and does not consult the definition, so an instance whose
// package is gone can still be previewed.
func PlanUninstall(application *v1beta1.Application, endpoints []ObservedEndpoint) UninstallPlan {
	plan := UninstallPlan{
		Application: v1beta1.ObjectRef{
			Group: api.Group, Version: "v1beta1", Kind: "Application",
			Namespace: application.Namespace, Name: application.Name,
		},
		ResourceVersion: application.ResourceVersion,
		Workloads:       append([]v1beta1.ObjectRef(nil), application.Status.Rendered...),
		Volumes:         make([]v1beta1.ObjectRef, 0, len(application.Spec.Volumes)),
	}
	for _, name := range application.Spec.Volumes {
		plan.Volumes = append(plan.Volumes, v1beta1.ObjectRef{
			Group: api.Group, Version: "v1beta1", Kind: "Volume",
			Namespace: application.Namespace, Name: name,
		})
	}
	sort.Slice(plan.Workloads, func(left, right int) bool {
		return identityOfRef(plan.Workloads[left]) < identityOfRef(plan.Workloads[right])
	})
	seen := map[string]bool{}
	for _, endpoint := range endpoints {
		if endpoint.TargetApp != application.Name {
			continue
		}
		if seen[identityOfRef(endpoint.Ref)] {
			continue
		}
		seen[identityOfRef(endpoint.Ref)] = true
		if endpoint.Attributed {
			plan.Adopted = append(plan.Adopted, endpoint.Ref)
			continue
		}
		plan.Untouched = append(plan.Untouched, UnmanagedResource{
			Object: endpoint.Ref,
			Reason: "入口未被 KOS 接管，卸载不会修改它",
		})
	}
	sort.Slice(plan.Adopted, func(left, right int) bool {
		return identityOfRef(plan.Adopted[left]) < identityOfRef(plan.Adopted[right])
	})
	sort.Slice(plan.Untouched, func(left, right int) bool {
		return identityOfRef(plan.Untouched[left].Object) < identityOfRef(plan.Untouched[right].Object)
	})
	if application.Status.Uninstall != nil {
		plan.Blocked = append([]v1beta1.ObjectRef(nil), application.Status.Uninstall.Blocked...)
		if len(plan.Blocked) > 0 {
			plan.Warnings = append(plan.Warnings, PlanWarning{
				Code:    UninstallWarningBlocked,
				Message: "卸载当前被 " + describe(plan.Blocked) + " 阻塞；阻塞解除前不会报告完成",
			})
		}
	}
	if len(plan.Volumes) > 0 {
		plan.Warnings = append(plan.Warnings, PlanWarning{
			Code:    UninstallWarningVolumesKept,
			Message: "卸载不改变卷及其声明的归属与内容；删除卷需要单独确认",
		})
	}
	return plan
}
