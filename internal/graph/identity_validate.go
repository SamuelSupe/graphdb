package graph

import "fmt"

func (g *Graph) validateIdentityIndexAvailable(entity Entity) error {
	return g.validateIdentityIndexAvailableWithSignatures(entity, g.identitySignatures(entity))
}

func (g *Graph) validateIdentityIndexAvailableWithSignatures(entity Entity, signatures []identitySignature) error {
	for _, signature := range signatures {
		owner := g.identityIndex[entity.Kind].At(signature.Value)
		if owner != "" && owner != entity.ID {
			return fmt.Errorf(
				"entity %q duplicates identity %q owned by %q",
				entity.ID,
				signature.Value,
				owner,
			)
		}
	}
	return nil
}
