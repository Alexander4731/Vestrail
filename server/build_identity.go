package server

import (
	"runtime"
	"runtime/debug"
)

// RuntimeBuildIdentity lets operators distinguish a tag from a locally modified
// build. Go embeds VCS information; release scripts can still set BuildVersion.
func RuntimeBuildIdentity() map[string]any {
	identity := map[string]any{"version": BuildVersion, "go_version": runtime.Version()}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				identity["revision"] = setting.Value
			case "vcs.time":
				identity["commit_time"] = setting.Value
			case "vcs.modified":
				identity["modified"] = setting.Value == "true"
			}
		}
	}
	return identity
}
