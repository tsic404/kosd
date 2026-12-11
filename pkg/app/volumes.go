package app

// MergeVolumeNames returns the volume set an installation writes into an
// application: the names the write submitted, in their order, followed by each
// declared name the submission does not already carry (C-32). A name appears
// once, because the application's volume set is a set.
func MergeVolumeNames(declared, submitted []string) []string {
	if len(declared) == 0 {
		return submitted
	}
	merged := make([]string, 0, len(submitted)+len(declared))
	seen := make(map[string]bool, len(submitted)+len(declared))
	for _, names := range [][]string{submitted, declared} {
		for _, name := range names {
			if seen[name] {
				continue
			}
			seen[name] = true
			merged = append(merged, name)
		}
	}
	return merged
}
