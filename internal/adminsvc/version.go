package adminsvc

import (
	"runtime/debug"
	"sync"
)

// Version is the version of urdr the program is built with, as its build
// information says: what an application records with what it registered,
// and what a console names as serving it.
var Version = sync.OnceValue(func() string {
	const module = "github.com/mashiro/urdr"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	if info.Main.Path == module {
		return info.Main.Version
	}
	for _, d := range info.Deps {
		if d.Path == module {
			if d.Replace != nil {
				return d.Replace.Version
			}
			return d.Version
		}
	}
	return ""
})
