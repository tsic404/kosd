package extension

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Constraint is a version range: space-separated comparators such as
// ">=1.2 <2.0". An empty constraint admits every version.
type Constraint struct {
	comparators []comparator
}

// comparator is one operator and version of a constraint.
type comparator struct {
	operator string
	version  version
}

// version is a dot-separated number sequence; a leading v is allowed so a
// capability's first version can be written v1 (C-09).
type version []int

// ParseConstraint parses a version range. Each comparator is an optional
// operator (>=, >, <=, <, =, ==) followed by a version; a bare version means
// equality.
func ParseConstraint(text string) (Constraint, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return Constraint{}, nil
	}
	constraint := Constraint{}
	for _, field := range strings.Fields(trimmed) {
		operator := ""
		value := field
		for _, candidate := range []string{">=", "<=", "==", ">", "<", "="} {
			if trimmedValue, found := strings.CutPrefix(field, candidate); found {
				operator, value = candidate, trimmedValue
				break
			}
		}
		parsed, err := parseVersion(value)
		if err != nil {
			return Constraint{}, fmt.Errorf("comparator %q: %w", field, err)
		}
		constraint.comparators = append(constraint.comparators, comparator{operator: operator, version: parsed})
	}
	return constraint, nil
}

// Allows reports whether a version satisfies every comparator.
func (c Constraint) Allows(text string) bool {
	if len(c.comparators) == 0 {
		return true
	}
	candidate, err := parseVersion(text)
	if err != nil {
		return false
	}
	for _, comparator := range c.comparators {
		order := compareVersions(candidate, comparator.version)
		switch comparator.operator {
		case ">=":
			if order < 0 {
				return false
			}
		case ">":
			if order <= 0 {
				return false
			}
		case "<=":
			if order > 0 {
				return false
			}
		case "<":
			if order >= 0 {
				return false
			}
		default:
			if order != 0 {
				return false
			}
		}
	}
	return true
}

// rangeBounds is one constraint as an interval (KOSD-C-16): the tightest lower
// and upper bound and whether each endpoint is exclusive. A missing bound leaves
// that side open.
type rangeBounds struct {
	low, high     version
	lowExclusive  bool
	highExclusive bool
	hasLow        bool
	hasHigh       bool
}

func (c Constraint) bounds() rangeBounds {
	bounds := rangeBounds{}
	for _, comparator := range c.comparators {
		switch comparator.operator {
		case ">=", ">":
			bounds.boundBelow(comparator.version, comparator.operator == ">")
		case "<=", "<":
			bounds.boundAbove(comparator.version, comparator.operator == "<")
		default:
			// A bare version is an exact target, so it bounds both sides and a
			// second, different target makes the range empty.
			bounds.boundBelow(comparator.version, false)
			bounds.boundAbove(comparator.version, false)
		}
	}
	return bounds
}

// boundBelow tightens the lower bound; at the same version an exclusive
// comparator is the stricter one.
func (b *rangeBounds) boundBelow(candidate version, exclusive bool) {
	if !b.hasLow || compareVersions(candidate, b.low) > 0 {
		b.low, b.lowExclusive, b.hasLow = candidate, exclusive, true
		return
	}
	if compareVersions(candidate, b.low) == 0 && exclusive {
		b.lowExclusive = true
	}
}

// boundAbove tightens the upper bound the same way.
func (b *rangeBounds) boundAbove(candidate version, exclusive bool) {
	if !b.hasHigh || compareVersions(candidate, b.high) < 0 {
		b.high, b.highExclusive, b.hasHigh = candidate, exclusive, true
		return
	}
	if compareVersions(candidate, b.high) == 0 && exclusive {
		b.highExclusive = true
	}
}

// satisfiable reports whether at least one version lies inside the bounds. An
// empty interval cannot satisfy a declaration whatever this kernel serves
// (KOSD-C-16).
func (b rangeBounds) satisfiable() bool {
	if !b.hasLow || !b.hasHigh {
		return true
	}
	switch compareVersions(b.low, b.high) {
	case -1:
		return true
	case 1:
		return false
	default:
		return !b.lowExclusive && !b.highExclusive
	}
}

// pageActionFloor returns the lowest framework API major.minor version the range
// admits and whether the range has a lower bound. A version only served on the
// major.minor axis counts with its own pair; an exclusive endpoint or a patch
// tail above it pushes the floor to the next minor version, which is what makes
// >1.1 <2.0 qualify for a package carrying the action role set (KOSD-C-16).
func (b rangeBounds) pageActionFloor() (version, bool) {
	if !b.hasLow {
		return version{}, false
	}
	lowest := b.low
	major, minor := 0, 0
	if len(lowest) > 0 {
		major = lowest[0]
	}
	if len(lowest) > 1 {
		minor = lowest[1]
	}
	tail := false
	if len(lowest) > 2 {
		for _, part := range lowest[2:] {
			if part != 0 {
				tail = true
				break
			}
		}
	}
	if b.lowExclusive || tail {
		minor++
	}
	return version{major, minor}, true
}

// parseVersion reads a dot-separated number sequence with an optional v prefix.
func parseVersion(text string) (version, error) {
	trimmed := strings.TrimSpace(text)
	trimmed = strings.TrimPrefix(trimmed, "v")
	if trimmed == "" {
		return nil, errors.New("version is empty")
	}
	parts := strings.Split(trimmed, ".")
	parsed := make(version, len(parts))
	for index, part := range parts {
		if part == "" {
			return nil, fmt.Errorf("version %q has an empty segment", text)
		}
		number, err := strconv.Atoi(part)
		if err != nil || number < 0 {
			return nil, fmt.Errorf("version %q is not a number sequence", text)
		}
		parsed[index] = number
	}
	return parsed, nil
}

// text renders the version in the dotted form a declared range writes.
func (v version) text() string {
	parts := make([]string, len(v))
	for index, part := range v {
		parts[index] = strconv.Itoa(part)
	}
	return strings.Join(parts, ".")
}

// compareVersions orders two versions; a missing segment counts as zero, so v1
// and v1.0 are the same version.
func compareVersions(left, right version) int {
	length := max(len(left), len(right))
	for index := 0; index < length; index++ {
		leftPart, rightPart := 0, 0
		if index < len(left) {
			leftPart = left[index]
		}
		if index < len(right) {
			rightPart = right[index]
		}
		switch {
		case leftPart < rightPart:
			return -1
		case leftPart > rightPart:
			return 1
		}
	}
	return 0
}
