package controlplane

import (
	"context"

	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
)

// ExtensionExecutorIdentity is the service account the installation binds its
// dedicated extension write grants to (ADR-048). The audit trail names it as
// the executor of an extension-class user write.
const ExtensionExecutorIdentity = "kos-extension-writer"

// WriteFailureAnnotation is the one annotation the executor writes on an
// accepted placeholder whose write reached a terminal failure (KOSD-C-105). It
// is a result, not desired state: the business spec and status stay untouched.
const WriteFailureAnnotation = "kos.tsic.top/write-failure"

// ExtensionInstall identifies the install instance and declaration version a
// class belongs to. A write is bound to both, so an old instance's request
// cannot be submitted after a reinstall (KOSD-C-103, KOSD-C-104).
type ExtensionInstall struct {
	// Identifier is the extension identity.
	Identifier string
	// Component is the system component object's name.
	Component string
	// UID is the component object's identity.
	UID string
	// Declaration is the verified package digest the class was read from.
	Declaration string
}

// ExtensionInstallSource resolves the install instance of one served class.
type ExtensionInstallSource interface {
	// InstallOf returns the install the class belongs to.
	InstallOf(group, kind string) (ExtensionInstall, bool)
}

// ExtensionWrite is one user write the executor submits. The control plane
// fills it from the authorized request; the executor re-verifies every field
// (KOSD-C-104).
type ExtensionWrite struct {
	// Verb is the operation.
	Verb Verb
	// Type and Ref name the exact class and target.
	Type ObjectType
	Ref  ObjectRef
	// Extension, InstallUID and Declaration bind the write to its install.
	Extension   string
	InstallUID  string
	Declaration string
	// Object is the desired object for a create or update.
	Object map[string]any
	// ResourceVersion is the version precondition of an update or delete.
	ResourceVersion string
	// Placeholder is the accepted placeholder whose failure result this write
	// records; it is empty for a normal write.
	Placeholder string
	// Failure is the stable reason code a failure result records.
	Failure string
}

// ExtensionWriter submits extension-class writes through the installation's
// executor identity (ADR-048). A failure before the request is sent or a
// confirmed refusal reports no side effects; a request whose answer is lost
// after it was sent may already have committed and reports unknown side
// effects. No other identity is used as a fallback (KOSD-C-104, NOTIFY-C-10).
type ExtensionWriter interface {
	Submit(ctx context.Context, write ExtensionWrite) (types.UID, *Error)
}

// extensionClass reports whether a class belongs to an extension. The kernel
// group and core are written by the control plane's own reconciliation; every
// other group is served by an installed component (KOSD-C-19).
func (s *Server) extensionClass(object ObjectType) bool {
	return object.Group != "" && object.Group != api.Group
}

// submitExtension routes one write of an extension class to the executor. It
// reports whether the class was an extension class: a kernel write keeps the
// control plane's own path. A surface without the executor seam keeps that path
// too, which is how read-only and test assemblies behave; the process assembly
// always wires the seam (KOSD-C-103).
func (s *Server) submitExtension(ctx context.Context, verb Verb, object ObjectType, ref ObjectRef, desired map[string]any, version, placeholder, failure string) (types.UID, bool, *Error) {
	if !s.extensionClass(object) || s.extensionWriter == nil {
		return "", false, nil
	}
	install := ExtensionInstall{}
	if s.extensionInstalls != nil {
		install, _ = s.extensionInstalls.InstallOf(object.Group, object.Kind)
	}
	uid, err := s.extensionWriter.Submit(ctx, ExtensionWrite{
		Verb:            verb,
		Type:            object,
		Ref:             ref,
		Extension:       install.Identifier,
		InstallUID:      install.UID,
		Declaration:     install.Declaration,
		Object:          desired,
		ResourceVersion: version,
		Placeholder:     placeholder,
		Failure:         failure,
	})
	if err != nil {
		return "", true, err
	}
	return uid, true, nil
}
