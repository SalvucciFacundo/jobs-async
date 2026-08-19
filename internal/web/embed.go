// Package web embeds the built React dashboard so the single binary serves
// the SPA and the API from one container. The placeholder dist/ directory is
// replaced by the real Vite build in the frontend work unit.
package web

import (
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"path"
)

//go:embed all:dist
var dist embed.FS

// root is the embedded filesystem rooted at the dist directory contents.
var root fs.FS

func init() {
	var err error
	root, err = fs.Sub(dist, "dist")
	if err != nil {
		// Programming invariant: dist is embedded at build time.
		panic(fmt.Sprintf("web: embedded dist unavailable: %v", err))
	}
}

// FS returns the embedded static assets, rooted at the dist directory.
func FS() fs.FS {
	return root
}

// Handler serves the embedded dashboard with SPA fallback. Unknown routes
// without a file extension render index.html so client-side routing works;
// missing assets with an extension return a real 404.
func Handler() http.Handler {
	fileServer := http.FileServer(http.FS(root))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := path.Clean("/" + r.URL.Path)
		if name == "/" {
			name = "index.html"
		} else {
			name = name[1:]
		}

		if path.Ext(name) != "" {
			// Explicit file reference (asset, page); serve or 404 as-is.
			fileServer.ServeHTTP(w, r)
			return
		}
		if _, err := fs.Stat(root, name); err == nil {
			fileServer.ServeHTTP(w, r)
			return
		}

		// SPA route: rewrite to the shell and serve index.html.
		r2 := r.Clone(r.Context())
		r2.URL.Path = "/"
		fileServer.ServeHTTP(w, r2)
	})
}
