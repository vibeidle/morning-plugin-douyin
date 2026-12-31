package version

import "runtime"

// Set via -ldflags "-X github.com/vibeidle/morning-plugin-douyin/internal/version.Version=..." at build time.
var (
	Version   = "0.0.0-dev"
	Commit    = ""
	BuildTime = ""
)

// Info describes the compiled douyin-engine binary version and platform.
type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit,omitempty"`
	BuildTime string `json:"buildTime,omitempty"`
	GoVersion string `json:"goVersion"`
	Platform  string `json:"platform"`
}

// Current returns the runtime version metadata.
func Current() Info {
	return Info{
		Version:   Version,
		Commit:    Commit,
		BuildTime: BuildTime,
		GoVersion: runtime.Version(),
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
}
