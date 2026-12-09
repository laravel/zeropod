package main

import (
	"testing"

	v1 "github.com/laravel/zeropod/api/shim/v1"
	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnnotationsToml(t *testing.T) {
	var parsed struct {
		PodAnnotations []string `toml:"pod_annotations"`
	}
	annotations, err := annotationsToml()
	require.NoError(t, err)
	require.NoError(t, toml.Unmarshal([]byte(annotations), &parsed))
	assert.Equal(t, v1.ContainerdAnnotations, parsed.PodAnnotations)
}
