// Codex support: configuration and authentication missing from the partial
// primary output. No raw bearer is retained in configuration or persistence.
package protocol

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"slices"
)

type actorPrincipal struct {
	actorID, unitID string
	role            Role
}
type canonicalConfig struct {
	caps         Caps
	units        []string
	credentials  []Credential
	unitSet      map[string]bool
	configSHA256 [32]byte
}

func validateAndDetachConfig(c Config) (canonicalConfig, error) {
	bad := func() (canonicalConfig, error) { return canonicalConfig{}, newLedgerError(ErrCodeSchema) }
	if len(c.Units) < 2 || len(c.Units) > HardMaxUnits || len(c.Credentials) < 1 || len(c.Credentials) > HardMaxCredentials {
		return bad()
	}
	values := []int{c.Caps.MaxCases, c.Caps.MaxEvents, c.Caps.MaxDocuments, c.Caps.MaxVersions, c.Caps.MaxVersionBytes, c.Caps.MaxCaseBytes, c.Caps.MaxTotalBytes}
	hard := []int{HardMaxCases, HardMaxEvents, HardMaxDocuments, HardMaxVersions, HardMaxVersionBytes, HardMaxCaseBytes, HardMaxTotalBytes}
	for i, n := range values {
		if n < 0 || n > hard[i] {
			return bad()
		}
	}
	unitSet := make(map[string]bool, len(c.Units))
	for _, u := range c.Units {
		if !validateIdentifier(u) || unitSet[u] {
			return bad()
		}
		unitSet[u] = true
	}
	actors := make(map[string]bool, len(c.Credentials))
	hashes := make(map[[32]byte]bool, len(c.Credentials))
	for _, a := range c.Credentials {
		if !validateIdentifier(a.ActorID) || !unitSet[a.UnitID] || actors[a.ActorID] || hashes[a.TokenSHA256] || (a.Role != RoleOperator && a.Role != RoleAuditor) {
			return bad()
		}
		actors[a.ActorID] = true
		hashes[a.TokenSHA256] = true
	}
	out := canonicalConfig{caps: c.Caps, units: slices.Clone(c.Units), credentials: slices.Clone(c.Credentials), unitSet: unitSet}
	slices.Sort(out.units)
	slices.SortFunc(out.credentials, func(a, b Credential) int {
		if a.ActorID < b.ActorID {
			return -1
		}
		if a.ActorID > b.ActorID {
			return 1
		}
		return 0
	})
	// This private digest binds normalized trusted configuration; never exported.
	wire := struct {
		Caps        Caps
		Credentials []Credential
		Units       []string
	}{out.caps, out.credentials, out.units}
	b, err := json.Marshal(wire)
	if err != nil {
		return bad()
	}
	out.configSHA256 = sha256.Sum256(b)
	return out, nil
}
func (s *Store) authenticate(bearer string) (actorPrincipal, error) {
	if len(bearer) != 64 {
		return actorPrincipal{}, newLedgerError(ErrCodeUnauthenticated)
	}
	for i := 0; i < len(bearer); i++ {
		c := bearer[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return actorPrincipal{}, newLedgerError(ErrCodeUnauthenticated)
		}
	}
	h := sha256.Sum256([]byte(bearer))
	var out actorPrincipal
	matched := 0
	for _, c := range s.cfg.credentials {
		if subtle.ConstantTimeCompare(h[:], c.TokenSHA256[:]) == 1 {
			out = actorPrincipal{actorID: c.ActorID, unitID: c.UnitID, role: c.Role}
			matched = 1
		}
	}
	if matched != 1 {
		return actorPrincipal{}, newLedgerError(ErrCodeUnauthenticated)
	}
	return out, nil
}
