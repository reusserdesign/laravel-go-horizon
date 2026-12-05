package horizon

import (
	"bytes"
	"embed"
	"encoding/json/v2"
	"html/template"
	"io/fs"
	"sync"

	laravel "go.laravel.com"
	"go.laravel.com/vite"
	"go.laravel.com/web"
)

// dist is the dashboard of laravel/horizon 5.52.0, its compiled Vue app
// unchanged. See dist/LICENSE.md.
//
//go:embed dist/app.js dist/app.css dist/styles.css dist/styles-dark.css
var dist embed.FS

//go:embed resources/layout.html
var layoutHTML string

var layout = template.Must(template.New("layout").Parse(layoutHTML))

// assets are the dashboard's scripts and styles, read once.
var assets = sync.OnceValues(func() (map[string]string, error) {
	files := map[string]string{}
	for _, name := range []string{"app.js", "app.css", "styles.css", "styles-dark.css"} {
		data, err := fs.ReadFile(dist, "dist/"+name)
		if err != nil {
			return nil, err
		}
		files[name] = string(data)
	}

	return files, nil
})

// page is what the layout renders.
type page struct {
	Name, CSRFToken, Nonce string
	Light, Dark, App       template.CSS
	Script                 template.JS
	Variables              template.JS
	IsDownForMaintenance   bool
}

// home serves the dashboard, a single-page application, on every path
// under Path that isn't the API's.
func home(r *web.Request) *web.Response {
	in := from(r)
	files, err := assets()
	if err != nil {
		return web.Fail(err)
	}
	variables, err := json.Marshal(struct {
		Path      string `json:"path"`
		ProxyPath string `json:"proxy_path"`
	}{Path: in.cfg.Path})
	if err != nil {
		return web.Fail(err)
	}
	p := page{
		Name:                 in.cfg.Name,
		Nonce:                vite.CSPNonce(r),
		Light:                template.CSS(files["styles.css"]),
		Dark:                 template.CSS(files["styles-dark.css"]),
		App:                  template.CSS(files["app.css"]),
		Script:               template.JS(files["app.js"]),
		Variables:            template.JS(variables),
		IsDownForMaintenance: laravel.IsDownForMaintenance(r),
	}
	if r.HasSession() {
		p.CSRFToken = r.Session().Token()
	}
	var out bytes.Buffer
	if err := layout.Execute(&out, p); err != nil {
		return web.Fail(err)
	}

	return web.HTML(out.String()).WithHeader("Cache-Control", "no-store")
}
