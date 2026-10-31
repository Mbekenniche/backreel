// Package store writes the history as compressed segments of JSON lines, and reads it
// back.
package store

import (
	"encoding/json"
	"time"
)

// Type says what a record holds.
type Type string

const (
	// Start opens a recording run. Between the record before it and a Start that is
	// not the first one, the history of every resource is unknown.
	Start Type = "START"
	// Types lists the resources a run watches.
	Types Type = "TYPES"
	// Snapshot holds one object of a keyframe. It counts only once its Keyframe follows.
	Snapshot Type = "SNAPSHOT"
	// Keyframe closes the complete state of one resource: the Count snapshots before it.
	Keyframe Type = "KEYFRAME"
	// Gap marks a resource whose history is unknown between Since and Time.
	Gap Type = "GAP"

	Added    Type = "ADDED"
	Modified Type = "MODIFIED"
	Deleted  Type = "DELETED"
)

// Record is one line of the history. Seq and Time are set when it is written.
type Record struct {
	Seq      uint64          `json:"seq"`
	Time     time.Time       `json:"time"`
	Type     Type            `json:"type"`
	Resource string          `json:"resource,omitempty"`
	RV       string          `json:"rv,omitempty"`
	Count    int             `json:"count,omitempty"`
	Since    time.Time       `json:"since,omitzero"`
	Types    []ResourceType  `json:"types,omitempty"`
	Object   json.RawMessage `json:"object,omitempty"`
	// Sealed holds the object encrypted with age; Object then keeps only what names it.
	Sealed []byte `json:"sealed,omitempty"`
}

// ResourceType describes a watched resource, so that the history reads without a cluster.
type ResourceType struct {
	ID         string   `json:"id"`
	Group      string   `json:"group,omitempty"`
	Version    string   `json:"version"`
	Name       string   `json:"name"`
	Kind       string   `json:"kind"`
	Namespaced bool     `json:"namespaced"`
	ShortNames []string `json:"shortNames,omitempty"`
}

// ResourceID names a resource in the history: v1/configmaps, apps/v1/deployments.
func ResourceID(group, version, name string) string {
	if group == "" {
		return version + "/" + name
	}
	return group + "/" + version + "/" + name
}
