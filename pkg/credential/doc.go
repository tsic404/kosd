// Package credential serves the control plane's private single-use channel
// credential delivery (KOSD-C-112 to KOSD-C-114). The entry is mounted on a
// private mutual-TLS listener, approves a request only for a bound installation
// controller, issues one attempt's input exactly once, and keeps every
// credential out of responses other than the one approved delivery.
package credential
