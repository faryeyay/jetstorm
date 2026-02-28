package events

import (
	"testing"
	"time"
)

func TestGenerateID_Deterministic(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	id1 := GenerateID("default", "my-pod", "BackOff", ts)
	id2 := GenerateID("default", "my-pod", "BackOff", ts)
	if id1 != id2 {
		t.Fatalf("same inputs should produce same ID: %s != %s", id1, id2)
	}
}

func TestGenerateID_DiffersOnTimestamp(t *testing.T) {
	ts1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ts2 := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	id1 := GenerateID("default", "my-pod", "BackOff", ts1)
	id2 := GenerateID("default", "my-pod", "BackOff", ts2)
	if id1 == id2 {
		t.Fatal("different timestamps should produce different IDs")
	}
}

func TestFingerprint_Deterministic(t *testing.T) {
	fp1 := Fingerprint("default/reasoner-a", "Pod", "default", "my-pod", "BackOff")
	fp2 := Fingerprint("default/reasoner-a", "Pod", "default", "my-pod", "BackOff")
	if fp1 != fp2 {
		t.Fatalf("same inputs should produce same fingerprint: %s != %s", fp1, fp2)
	}
}

func TestFingerprint_DiffersOnScope(t *testing.T) {
	fp1 := Fingerprint("ns-a/reasoner-1", "Pod", "default", "my-pod", "BackOff")
	fp2 := Fingerprint("ns-b/reasoner-2", "Pod", "default", "my-pod", "BackOff")
	if fp1 == fp2 {
		t.Fatal("different scopes should produce different fingerprints")
	}
}

func TestFingerprint_DiffersOnResource(t *testing.T) {
	fp1 := Fingerprint("default/r", "Pod", "default", "pod-a", "BackOff")
	fp2 := Fingerprint("default/r", "Pod", "default", "pod-b", "BackOff")
	if fp1 == fp2 {
		t.Fatal("different resource names should produce different fingerprints")
	}
}

func TestFingerprint_DiffersOnReason(t *testing.T) {
	fp1 := Fingerprint("default/r", "Pod", "default", "my-pod", "BackOff")
	fp2 := Fingerprint("default/r", "Pod", "default", "my-pod", "OOMKilled")
	if fp1 == fp2 {
		t.Fatal("different reasons should produce different fingerprints")
	}
}
