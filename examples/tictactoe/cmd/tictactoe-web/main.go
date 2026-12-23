// Command tictactoe-web serves the browser page of the tic-tac-toe example,
// and the JavaScript client it uses, from a checkout of the repository:
//
//	go run ./examples/tictactoe/cmd/tictactoe-web
//
// The page plays on an mtserver that runs the example as game 1, at
// ws://localhost:7301 unless the page's address ends in
// ?server=ws://<host>:<port>. As the page comes from another origin than the
// server, the server must allow it with MTSERVER_WS_ORIGINS=localhost:8080.
//
// The flag -addr sets the address to listen on, 127.0.0.1:8080 by default,
// and -root the repository's root, the current directory by default.
package main

import (
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "the address to listen on")
	root := flag.String("root", ".", "the root of the repository's checkout")
	flag.Parse()
	h, err := newHandler(*root)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{
		Addr:              *addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
	}
	log.Printf("open %s, and start mtserver with MTSERVER_WS_ORIGINS=%s", pageURL(*addr), pageHost(*addr))
	log.Fatal(srv.ListenAndServe())
}

// pageHost is the host and port a browser on this machine reaches addr at.
func pageHost(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && (ip.IsLoopback() || ip.IsUnspecified())) {
		host = "localhost"
	}
	return net.JoinHostPort(host, port)
}

func pageURL(addr string) string { return "http://" + pageHost(addr) + "/" }

// newHandler serves the example's page at / and the JavaScript client's
// source at /sdk/, both from the checkout at root, and nothing else.
func newHandler(root string) (http.Handler, error) {
	page, err := newFiles(root, "examples/tictactoe/web")
	if err != nil {
		return nil, err
	}
	client, err := newFiles(root, "sdk/js/src")
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /", page)
	mux.Handle("GET /sdk/", http.StripPrefix("/sdk/", client))
	return mux, nil
}

// newFiles serves the files in dir, a folder of the checkout at root. It
// stays open for as long as the program runs.
func newFiles(root, dir string) (http.Handler, error) {
	r, err := os.OpenRoot(filepath.Join(root, filepath.FromSlash(dir)))
	if err != nil {
		return nil, fmt.Errorf("%w; run this in the root of the mtserver checkout, or name it with -root", err)
	}
	return http.FileServerFS(unlisted{r.FS()}), nil
}

// unlisted is a file system whose folders can be opened only when they have
// an index.html, which the file server then shows instead of a listing.
type unlisted struct{ fs.FS }

// Open implements fs.FS.
func (u unlisted) Open(name string) (fs.File, error) {
	f, err := u.FS.Open(name)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && info.IsDir() {
		_, err = fs.Stat(u.FS, path.Join(name, "index.html"))
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
