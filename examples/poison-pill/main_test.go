package main

import "testing"

func TestHandle(t *testing.T) {
	poison := []byte(`{"id":2,"amount":30,}`)
	if err := handle(poison, false); err == nil {
		t.Errorf("handle(%s, false) = nil, want a decode error", poison)
	}
	if err := handle(poison, true); err != nil {
		t.Errorf("handle(%s, true) = %v, want nil", poison, err)
	}
}
