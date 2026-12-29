package api

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

const testScript = "console.log('dashboard');"

func testAssetServer(t *testing.T) http.Handler {
	t.Helper()
	assets, err := loadWebAssets(fstest.MapFS{
		"index.html":         {Data: []byte("<!doctype html>" + strings.Repeat("<p>dashboard</p>", 50))},
		"assets/index-a1.js": {Data: []byte(strings.Repeat(testScript, 100))},
		"assets/tiny-b2.js":  {Data: []byte("1")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return webAssetServer(assets)
}

func getAsset(h http.Handler, path string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("GET", path, nil)
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestWebAssetsAreCompressed(t *testing.T) {
	h := testAssetServer(t)
	want := strings.Repeat(testScript, 100)

	packed := getAsset(h, "/assets/index-a1.js", "Accept-Encoding", "br, gzip")
	if got := packed.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", got)
	}
	if packed.Body.Len() >= len(want) {
		t.Errorf("sent %d bytes for a file of %d", packed.Body.Len(), len(want))
	}
	zr, err := gzip.NewReader(bytes.NewReader(packed.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(zr); err != nil || string(got) != want {
		t.Fatalf("unpacked %d bytes, error %v; want the file", len(got), err)
	}

	plain := getAsset(h, "/assets/index-a1.js")
	if plain.Header().Get("Content-Encoding") != "" || plain.Body.String() != want {
		t.Errorf("a client that does not take gzip got something else than the file")
	}
	if plain.Header().Get("ETag") == packed.Header().Get("ETag") {
		t.Error("both encodings share an ETag")
	}
	for _, rr := range []*httptest.ResponseRecorder{packed, plain} {
		if got := rr.Header().Get("Vary"); got != "Accept-Encoding" {
			t.Errorf("Vary = %q", got)
		}
		if got := rr.Header().Get("Content-Type"); got != "text/javascript; charset=utf-8" {
			t.Errorf("Content-Type = %q", got)
		}
	}
	if got := getAsset(h, "/assets/tiny-b2.js", "Accept-Encoding", "gzip").Header().Get("Content-Encoding"); got != "" {
		t.Errorf("a file that gzip makes larger was sent as %q", got)
	}
}

func TestWebAssetsAreCached(t *testing.T) {
	h := testAssetServer(t)
	if got := getAsset(h, "/assets/index-a1.js").Header().Get("Cache-Control"); !strings.Contains(got, "immutable") {
		t.Errorf("hashed asset: Cache-Control = %q", got)
	}
	for _, path := range []string{"/", "/index.html", "/partitions"} {
		index := getAsset(h, path, "Accept-Encoding", "gzip")
		if index.Code != http.StatusOK || index.Header().Get("Cache-Control") != "no-cache" {
			t.Errorf("%s: %d, Cache-Control = %q", path, index.Code, index.Header().Get("Cache-Control"))
		}
		again := getAsset(h, path, "Accept-Encoding", "gzip", "If-None-Match", index.Header().Get("ETag"))
		if again.Code != http.StatusNotModified || again.Body.Len() != 0 {
			t.Errorf("%s again: %d with %d bytes, want 304 with none", path, again.Code, again.Body.Len())
		}
	}
}

func TestWebAssetsMissingFileIsNotIndex(t *testing.T) {
	if rr := getAsset(testAssetServer(t), "/assets/index-old.js"); rr.Code != http.StatusNotFound {
		t.Errorf("a script that is gone: %d (%s)", rr.Code, rr.Header().Get("Content-Type"))
	}
}

func TestAcceptsGzip(t *testing.T) {
	for accept, want := range map[string]bool{
		"": false, "gzip": true, "GZIP": true, "deflate, gzip;q=0.5": true, "br": false,
		"gzip;q=0": false, "gzip; q=0.0": false, "*": true, "*;q=0": false, "*, gzip;q=0": false, "gzip;q=x": false,
	} {
		if got := acceptsGzip(accept); got != want {
			t.Errorf("acceptsGzip(%q) = %v", accept, got)
		}
	}
}
