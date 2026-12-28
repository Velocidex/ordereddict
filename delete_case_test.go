package ordereddict

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDeleteCaseInsensitive(t *testing.T) {
	d := NewDict().SetCaseInsensitive()
	d.Set("FOO", "bar")

	d.Delete("foo")

	assert.Equal(t, 0, d.Len())
	assert.Empty(t, d.Keys())

	val, pres := d.Get("FOO")
	assert.False(t, pres)
	assert.Nil(t, val)

	// Deleting using the original casing should also clear the normalized entry.
	d.Set("Baz", 42)
	d.Delete("Baz")
	assert.Equal(t, 0, d.Len())
	val, pres = d.Get("baz")
	assert.False(t, pres)
	assert.Nil(t, val)
}
