package riverstream

import "runtime/debug"

// Version is the semantic version of the riverstream module.
const Version = "0.1.0"

// VersionString returns Version, followed by the short VCS revision the
// binary was built from when that is known. A revision of a dirty tree is
// marked with "dirty" so that an ad-hoc build is never mistaken for a commit.
func VersionString() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return Version
	}
	var revision string
	var modified bool
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.modified":
			modified = setting.Value == "true"
		}
	}
	if len(revision) < 7 {
		return Version
	}
	if modified {
		return Version + "+dirty." + revision[:7]
	}
	return Version + "+" + revision[:7]
}
