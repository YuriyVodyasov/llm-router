package version

import "fmt"

//nolint:gochecknoglobals // for LDFLAGS
var (
	name    string
	version string
	commit  string
	date    string
	dirty   string
)

type Version struct {
	Name   string `json:"name"`
	Ver    string `json:"version"`
	Commit string `json:"commit"`
	Date   string `json:"build_date"`
	Dirty  string `json:"dirty"`
}

func New() *Version {
	return &Version{
		Name:   name,
		Ver:    version,
		Commit: commit,
		Date:   date,
		Dirty:  dirty,
	}
}

func (v Version) String() string {
	return fmt.Sprintf("name: %s, version: %s, commit: %s, build date: %s, dirty: %s",
		v.Name,
		v.Ver,
		v.Commit,
		v.Date,
		v.Dirty)
}
