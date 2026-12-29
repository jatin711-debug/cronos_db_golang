package api

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"
)

// webAssetTypes names the content types of the dashboard's files. The mime
// package takes them from the registry on Windows, where an installed program
// can turn .js into text/plain, which browsers refuse to run under nosniff.
var webAssetTypes = map[string]string{
	".html": "text/html; charset=utf-8",
	".js":   "text/javascript; charset=utf-8",
	".css":  "text/css; charset=utf-8",
	".json": "application/json",
	".svg":  "image/svg+xml",
	".txt":  "text/plain; charset=utf-8",
}

// webAsset is one file of the dashboard, held ready to send.
type webAsset struct {
	contentType  string
	cacheControl string
	etag         string
	body         []byte
	// gzipped is nil when compressing the file does not make it smaller.
	gzipped []byte
}

// loadWebAssets reads every file under root and compresses it once, so that a
// request costs neither.
func loadWebAssets(root fs.FS) (map[string]*webAsset, error) {
	assets := make(map[string]*webAsset)
	err := fs.WalkDir(root, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(body)
		asset := &webAsset{
			contentType: webAssetTypes[path.Ext(name)],
			// The name stays while the content changes with a release, so the
			// browser has to ask, and mostly hears that nothing changed.
			cacheControl: "no-cache",
			etag:         hex.EncodeToString(sum[:16]),
			body:         body,
		}
		if asset.contentType == "" {
			asset.contentType = http.DetectContentType(body)
		}
		if strings.HasPrefix(name, webHashedDir) {
			// The build puts a hash of the content in these names.
			asset.cacheControl = "public, max-age=31536000, immutable"
		}
		var packed bytes.Buffer
		zw, err := gzip.NewWriterLevel(&packed, gzip.BestCompression)
		if err != nil {
			return err
		}
		if _, err := zw.Write(body); err != nil {
			return err
		}
		if err := zw.Close(); err != nil {
			return err
		}
		if packed.Len() < len(body) {
			asset.gzipped = packed.Bytes()
		}
		assets[name] = asset
		return nil
	})
	return assets, err
}

// webHashedDir holds the files whose names carry a hash of their content.
const webHashedDir = "assets/"

// ServeHTTP sends the file, compressed when the browser takes that.
func (a *webAsset) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	header := w.Header()
	header.Set("Content-Type", a.contentType)
	header.Set("Cache-Control", a.cacheControl)
	body, etag := a.body, a.etag
	if a.gzipped != nil {
		header.Set("Vary", "Accept-Encoding")
		if acceptsGzip(r.Header.Get("Accept-Encoding")) {
			header.Set("Content-Encoding", "gzip")
			body, etag = a.gzipped, etag+"-gz"
		}
	}
	header.Set("ETag", `"`+etag+`"`)
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(body))
}

// acceptsGzip reports whether an Accept-Encoding header allows gzip.
func acceptsGzip(accept string) bool {
	allowed := false
	for _, item := range strings.Split(accept, ",") {
		coding, params, _ := strings.Cut(item, ";")
		coding = strings.ToLower(strings.TrimSpace(coding))
		if coding != "gzip" && coding != "*" {
			continue
		}
		weight := 1.0
		if q, found := strings.CutPrefix(strings.ToLower(strings.TrimSpace(params)), "q="); found {
			parsed, err := strconv.ParseFloat(q, 64)
			if err != nil {
				continue
			}
			weight = parsed
		}
		if coding == "gzip" {
			return weight > 0
		}
		allowed = weight > 0
	}
	return allowed
}

// webAssetServer serves the dashboard. A path that names no file gets
// index.html, so that React Router renders the route client-side. Below
// assets/ it gets a 404 instead: HTML in place of a script that an upgrade
// removed would only hide what is wrong.
func webAssetServer(assets map[string]*webAsset) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		asset := assets[name]
		if asset == nil && !strings.HasPrefix(name, webHashedDir) {
			asset = assets["index.html"]
		}
		if asset == nil {
			http.NotFound(w, r)
			return
		}
		asset.ServeHTTP(w, r)
	})
}
