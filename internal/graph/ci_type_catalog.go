package graph

import (
	"fmt"
	"sort"
)

// CITypeCatalog is the minimal graph state required to list CI types. It does
// not retain entities, edges, or the indexes derived from them.
type CITypeCatalog struct {
	items map[string]CIType
}

func NewCITypeCatalog(ciTypes []CIType) (CITypeCatalog, error) {
	catalog := CITypeCatalog{items: make(map[string]CIType, len(ciTypes))}
	if err := catalog.ApplyMutations(Mutations{UpsertCITypes: ciTypes}); err != nil {
		return CITypeCatalog{}, err
	}
	return catalog, nil
}

func (c CITypeCatalog) Clone() CITypeCatalog {
	cloned := CITypeCatalog{items: make(map[string]CIType, len(c.items))}
	for name, ciType := range c.items {
		cloned.items[name] = copyCIType(ciType)
	}
	return cloned
}

func (c CITypeCatalog) Len() int {
	return len(c.items)
}

func (c CITypeCatalog) List() []CIType {
	items := make([]CIType, 0, len(c.items))
	for _, ciType := range c.items {
		items = append(items, copyCIType(ciType))
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].Name < items[j].Name
	})
	return items
}

// ApplyMutations advances only the CI type portion of a commit. Validation is
// performed on a private copy so an invalid update cannot corrupt the cache.
func (c *CITypeCatalog) ApplyMutations(mutations Mutations) error {
	next := c.Clone()
	for _, name := range mutations.DeleteCITypes {
		if name == "" {
			return fmt.Errorf("delete ci type name is required")
		}
		delete(next.items, name)
	}
	for _, ciType := range mutations.UpsertCITypes {
		normalized, err := normalizeCIType(ciType)
		if err != nil {
			return err
		}
		next.items[normalized.Name] = normalized
	}
	validationGraph := New()
	validationGraph.CITypes = next.items
	if err := validationGraph.validateCITypes(); err != nil {
		return err
	}
	c.items = next.items
	return nil
}
