// Package install renders and applies the deployment of this project's
// control-plane workload, the object definitions and the permissions it runs
// as. It is the fixture the kernel's acceptance cases use to stand the
// control plane up (KOSD-AC-49, KOSD-AC-56, KOSD-AC-74, KOSD-AC-84), and the
// renderer that config/deploy/kos-control-plane.yaml is pinned against.
//
// The install invariant of C-15 and the injection list of C-58 live in the
// install path itself: a run takes a snapshot before and after, reads the API
// server audit log between them and reports what it measured. An install whose
// audit cannot be read reports an unmeasured window instead of claiming the
// promise held (ADR-017).
//
// The installation, uninstall, rescue and KOS self-upgrade flows as delivered
// products belong to tsic404/kosadm (ADM-C-54, ADM-C-55); kosd keeps the
// first-Owner claim window and the identity store the control plane serves
// (pkg/identity, C-63, C-68).
package install
