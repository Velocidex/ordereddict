package ordereddict

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMarshalJSONSelfReferenceAndConcurrency(t *testing.T) {
	d := NewDict()
	d.Set("self", d)

	raw, err := d.MarshalJSON()
	assert.NoError(t, err)
	assert.Equal(t, "{}", string(raw))

	d2 := NewDict()
	d2.Set("a", 1)
	d2.Set("self", d2)
	raw2, err := d2.MarshalJSON()
	assert.NoError(t, err)
	assert.Equal(t, `{"a":1}`, string(raw2))

	// Exercise concurrent MarshalJSON and Set under -race.
	d3 := NewDict()
	d3.Set("k", 0)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				d3.Set("k", id*100+j)
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_, _ = d3.MarshalJSON()
			}
		}()
	}
	wg.Wait()
}
