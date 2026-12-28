// Package relaytest starts the program in ../check in front of a Go server and talks to it.
package relaytest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

var (
	addr     string
	sock     string
	mu       sync.Mutex
	said     []string
	gone     atomic.Int64 // requests whose client left
	proc     *exec.Cmd
	upgraded atomic.Int64
)

func backend() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("X-Len", fmt.Sprint(len(b)))
		w.Header().Set("X-Sum", fmt.Sprintf("%x", sha256.Sum256(b)))
		w.Header().Set("X-Chunked", fmt.Sprint(len(r.TransferEncoding) > 0))
		w.Write(b)
	})
	m.HandleFunc("/two", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Two", "theirs")
		w.Header().Add("Server-Timing", "db;dur=1")
		w.Header().Add("Server-Timing", "cache;desc=\"x\"")
		w.Header().Set("X-Hidden-One", "1")
		if v := r.URL.Query().Get("vary"); v != "" {
			w.Header().Set("Vary", v)
		}
	})
	m.HandleFunc("/head", func(w http.ResponseWriter, r *http.Request) {
		for k, v := range r.Header {
			fmt.Fprintf(w, "%s=%s\n", k, strings.Join(v, "|"))
		}
		fmt.Fprintf(w, "host=%s uri=%s proto=%s\n", r.Host, r.RequestURI, r.Proto)
	})
	m.HandleFunc("/early", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		http.Error(w, "too large", 413)
	})
	m.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; ; i++ {
			fmt.Fprintf(w, "data: %d\n\n", i)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				gone.Add(1)
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	})
	m.HandleFunc("/big", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("length") {
			w.Header().Set("Content-Length", fmt.Sprint(64<<20))
		}
		piece := bytes.Repeat([]byte("0123456789abcdef"), 4096)
		for i := 0; i < 1024; i++ {
			if _, err := w.Write(piece); err != nil {
				return
			}
		}
	})
	m.HandleFunc("/status/{n}", func(w http.ResponseWriter, r *http.Request) {
		var n int
		fmt.Sscan(r.PathValue("n"), &n)
		w.WriteHeader(n)
	})
	m.HandleFunc("/hints", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Link", "</a.css>")
		w.WriteHeader(103)
		io.WriteString(w, "after")
	})
	m.HandleFunc("/cut", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		io.WriteString(w, "short")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	m.HandleFunc("/none", func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) })
	m.HandleFunc("/up", func(w http.ResponseWriter, r *http.Request) {
		c, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		upgraded.Add(1)
		io.WriteString(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+r.Header.Get("Upgrade")+"\r\n\r\nhello ")
		rw.Flush()
		io.Copy(c, rw)
	})
	m.HandleFunc("/old", func(w http.ResponseWriter, r *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		io.WriteString(c, "HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\nuntil the end")
		c.Close()
	})
	return m
}

func TestMain(m *testing.M) {
	dir, _ := os.MkdirTemp("", "relay")
	sock = filepath.Join(dir, "s")
	l, err := net.Listen("unix", sock)
	if err != nil {
		panic(err)
	}
	t, _ := net.Listen("tcp", "127.0.0.1:0")
	quiet := &http.Server{Handler: backend(), ErrorLog: nil}
	go quiet.Serve(l)
	go quiet.Serve(t)
	proc = exec.Command(os.Getenv("CHECK"), "0", sock, t.Addr().String())
	out, _ := proc.StdoutPipe()
	proc.Stderr = os.Stderr
	if err := proc.Start(); err != nil {
		panic(err)
	}
	r := bufio.NewReader(out)
	line, err := r.ReadString('\n')
	if err != nil {
		panic(err)
	}
	addr = "127.0.0.1:" + strings.TrimSpace(strings.TrimPrefix(line, "listening "))
	go func() {
		for {
			s, err := r.ReadString('\n')
			if err != nil {
				return
			}
			mu.Lock()
			said = append(said, strings.TrimSpace(s))
			mu.Unlock()
		}
	}()
	code := m.Run()
	proc.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- proc.Wait() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		fmt.Println("the relay didn't stop")
		proc.Process.Kill()
		code = 1
	}
	os.RemoveAll(dir)
	os.Exit(code)
}

func heard(t *testing.T, want string) {
	t.Helper()
	for range 60 {
		mu.Lock()
		for _, s := range said {
			if s == want {
				mu.Unlock()
				return
			}
		}
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Errorf("no report %q in %d, the last: %q", want, len(said), said[max(0, len(said)-3):])
}

func req(method, host, target string, body io.Reader) *http.Request {
	r, err := http.NewRequest(method, "http://"+addr+target, body)
	if err != nil {
		panic(err)
	}
	r.Host = host
	return r
}

func do(t *testing.T, r *http.Request) (*http.Response, string) {
	t.Helper()
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, string(b)
}

// raw sends text on a new connection and reads until it ends, or for a second.
func raw(t *testing.T, parts ...string) string {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, p := range parts {
		if i > 0 {
			time.Sleep(30 * time.Millisecond)
		}
		io.WriteString(c, p)
	}
	c.SetReadDeadline(time.Now().Add(time.Second))
	b, _ := io.ReadAll(c)
	return string(b)
}

func TestAnswer(t *testing.T) {
	res, body := do(t, req("GET", "answer.test", "/a%20b?q=1", nil))
	if res.StatusCode != 418 || body != "GET /a%20b?q=1" || res.Header.Get("X-Peer") != "127.0.0.1" {
		t.Error(res.StatusCode, body, res.Header)
	}
	if res, body = do(t, req("HEAD", "answer.test", "/", nil)); body != "" || res.ContentLength != 6 {
		t.Error(res.ContentLength, body)
	}
}

func TestHeadersGoOn(t *testing.T) {
	r := req("GET", "h.test", "/head?x=%2F", nil)
	r.Header = http.Header{"X-Many": {"a", "b"}, "X-Secret": {"s"}, "X-Real-Ip": {"forged"}, "Connection": {"X-Hop"}, "X-Hop": {"h"}, "Te": {"trailers"}}
	res, body := do(t, r)
	for _, want := range []string{"X-Many=a|b\n", "X-Real-Ip=127.0.0.1\n", "host=h.test uri=/head?x=%2F proto=HTTP/1.1\n"} {
		if !strings.Contains(body, want) {
			t.Errorf("no %q in %s", want, body)
		}
	}
	for _, no := range []string{"X-Secret", "forged", "X-Hop", "Te="} {
		if strings.Contains(body, no) {
			t.Errorf("%q in %s", no, body)
		}
	}
	if res.Header.Get("X-Relay") != "yes" || res.Header.Get("Connection") != "" || res.Close {
		t.Error(res.Header, res.Close)
	}
}

func TestBodies(t *testing.T) {
	for _, n := range []int{0, 1, 1000, 65536, 300000, 20 << 20} {
		b := make([]byte, n)
		rand.New(rand.NewSource(int64(n))).Read(b)
		sum := fmt.Sprintf("%x", sha256.Sum256(b))
		for _, chunked := range []bool{false, true} {
			var body io.Reader = bytes.NewReader(b)
			if chunked {
				body = struct{ io.Reader }{body}
			}
			res, got := do(t, req("POST", fmt.Sprintf("b%d-%v.test", n, chunked), "/echo", body))
			if res.Header.Get("X-Sum") != sum || got != string(b) {
				t.Errorf("%d %v: %s bytes arrived, %d came back", n, chunked, res.Header.Get("X-Len"), len(got))
			}
		}
		heard(t, fmt.Sprintf("ended b%d-false.test 200 %d %d", n, n, n))
	}
}

func TestBigAnswers(t *testing.T) {
	for _, q := range []string{"", "?length"} {
		res, body := do(t, req("GET", "big.test", "/big"+q, nil))
		if len(body) != 64<<20 {
			t.Error(q, len(body), res.Header)
		}
	}
}

func memory() (kb int) {
	out, _ := exec.Command("ps", "-o", "rss=", "-p", fmt.Sprint(proc.Process.Pid)).Output()
	fmt.Sscan(string(out), &kb)
	return kb
}

func TestSlowReader(t *testing.T) {
	before := memory()
	res, err := http.DefaultClient.Do(req("GET", "slowreader.test", "/big?length", nil))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	kb := memory() - before
	n, _ := io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if n != 64<<20 || kb > 8000 {
		t.Errorf("%d bytes, %d KB more in memory", n, kb)
	}
}

func TestStatusesWithoutABody(t *testing.T) {
	c, _ := net.Dial("tcp", addr)
	defer c.Close()
	c.SetDeadline(time.Now().Add(3 * time.Second))
	r := bufio.NewReader(c)
	for _, x := range [][2]string{{"GET", "/status/204"}, {"GET", "/status/304"}, {"HEAD", "/big?length"}, {"GET", "/status/200"}, {"HEAD", "/stream"}} {
		fmt.Fprintf(c, "%s %s HTTP/1.1\r\nHost: s.test\r\n\r\n", x[0], x[1])
		q, _ := http.NewRequest(x[0], "/", nil)
		res, err := http.ReadResponse(r, q)
		if err != nil {
			t.Fatal(x, err)
		}
		b, _ := io.ReadAll(res.Body)
		if len(b) > 0 || res.Close {
			t.Error(x, len(b), res.Close)
		}
	}
}

func TestStreamAndLeaving(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	res, err := http.DefaultClient.Do(req("GET", "stream.test", "/stream", nil).WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	r, began := bufio.NewReader(res.Body), time.Now()
	for i := range 5 {
		s, err := r.ReadString('\n')
		if err != nil || s != fmt.Sprintf("data: %d\n", i) {
			t.Fatal(s, err)
		}
		r.ReadString('\n')
	}
	if d := time.Since(began); d > 600*time.Millisecond {
		t.Error("the events took", d)
	}
	before := gone.Load()
	cancel()
	for range 40 {
		if gone.Load() > before {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Error("the server didn't notice that the client left")
}

func TestUpgrade(t *testing.T) {
	c, _ := net.Dial("tcp", addr)
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	io.WriteString(c, "GET /up HTTP/1.1\r\nHost: up.test\r\nConnection: keep-alive, Upgrade\r\nUpgrade: test\r\n\r\nfirst ")
	r := bufio.NewReader(c)
	res, err := http.ReadResponse(r, nil)
	if err != nil || res.StatusCode != 101 || res.Header.Get("Upgrade") != "test" {
		t.Fatal(res, err)
	}
	b := make([]byte, 12)
	if _, err := io.ReadFull(r, b); err != nil || string(b) != "hello first " {
		t.Fatalf("%q %v", b, err)
	}
	big := bytes.Repeat([]byte("x"), 3<<20)
	go c.Write(big)
	if n, err := io.ReadFull(r, big); err != nil {
		t.Fatal(n, err)
	}
	time.Sleep(3500 * time.Millisecond) // longer than idle_ms
	io.WriteString(c, "later")
	if _, err := io.ReadFull(r, b[:5]); err != nil || string(b[:5]) != "later" {
		t.Fatalf("%q %v", b[:5], err)
	}
	c.Close()
	heard(t, fmt.Sprintf("ended up.test 101 %d %d", 3<<20+6+5, 3<<20+6+6+5))
}

func TestFailures(t *testing.T) {
	for _, x := range [][3]string{{"gone.test", "/", "failed gone false\n"}, {"goneaddress.test", "/", "failed goneaddress false\n"}, {"none.test", "/none", "failed none.test true\n"}} {
		if res, body := do(t, req("GET", x[0], x[1], nil)); res.StatusCode != 502 || body != x[2] {
			t.Error(x, res.StatusCode, body)
		}
	}
	if res, body := do(t, req("POST", "back.test", "/echo", strings.NewReader("kept"))); res.StatusCode != 200 || body != "kept" {
		t.Error("passed on after a failure:", res.StatusCode, body)
	}
	if res, body := do(t, req("POST", "address.test", "/echo", strings.NewReader("tcp"))); res.StatusCode != 200 || body != "tcp" {
		t.Error("over TCP:", res.StatusCode, body)
	}
	if got := raw(t, "GET /cut HTTP/1.1\r\nHost: cut.test\r\n\r\n"); !strings.HasSuffix(got, "\r\n\r\nshort") {
		t.Errorf("cut: %q", got)
	}
}

func TestEarlyAnswer(t *testing.T) {
	got := raw(t, "POST /early HTTP/1.1\r\nHost: e.test\r\nContent-Length: 1000000\r\n\r\n"+strings.Repeat("a", 5000))
	if !strings.HasPrefix(got, "HTTP/1.1 413 ") || !strings.HasSuffix(got, "too large\n") {
		t.Errorf("%q", got)
	}
}

func TestSmallThings(t *testing.T) {
	if res, body := do(t, req("GET", "x.test", "/hints", nil)); body != "after" {
		t.Error(res.StatusCode, body)
	}
	if got := raw(t, "GET /old HTTP/1.1\r\nHost: x.test\r\n\r\n"); !strings.HasPrefix(got, "HTTP/1.1 200 ") || !strings.HasSuffix(got, "until the end") || !strings.Contains(got, "Connection: close\r\n") {
		t.Errorf("until the end: %q", got)
	}
	if got := raw(t, "GET /echo HTTP/1.0\r\nHost: x.test\r\n\r\n"); !strings.HasPrefix(got, "HTTP/1.1 200 ") || !strings.Contains(got, "Connection: close\r\n") {
		t.Errorf("HTTP/1.0: %q", got)
	}
	expect := raw(t, "POST /echo HTTP/1.1\r\nHost: x.test\r\nConnection: close\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n", "abc")
	if !strings.HasPrefix(expect, "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 ") || !strings.HasSuffix(expect, "abc") {
		t.Errorf("expect: %q", expect)
	}
	several := raw(t, "GET /1 HTTP/1.1\r\nHost: answer.test\r\n\r\nPOST /echo HTTP/1.1\r\nHost: x.test\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\nGET /3 HTTP/1.1\r\nHost: answer.test\r\nConnection: close\r\n\r\n")
	if strings.Count(several, "HTTP/1.1 418 ") != 2 || strings.Count(several, "HTTP/1.1 200 ") != 1 || !strings.HasSuffix(several, "GET /3") {
		t.Errorf("several at once: %q", several)
	}
	if got := raw(t, "GE", "T /p HTT", "P/1.1\r\nHost: answer.test\r\nConnection: close\r", "\n\r", "\n"); !strings.HasSuffix(got, "GET /p") {
		t.Errorf("in pieces: %q", got)
	}
}

func TestMalformed(t *testing.T) {
	for name, text := range map[string]string{
		"both lengths":    "POST /echo HTTP/1.1\r\nHost: x.test\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		"two lengths":     "POST /echo HTTP/1.1\r\nHost: x.test\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd",
		"signed length":   "POST /echo HTTP/1.1\r\nHost: x.test\r\nContent-Length: +3\r\n\r\nabc",
		"other coding":    "POST /echo HTTP/1.1\r\nHost: x.test\r\nTransfer-Encoding: xchunked\r\n\r\n0\r\n\r\n",
		"space in a name": "GET /echo HTTP/1.1\r\nHost: x.test\r\nX-A : b\r\n\r\n",
		"folded":          "GET /echo HTTP/1.1\r\nHost: x.test\r\nX-A: b\r\n c\r\n\r\n",
		"no host":         "GET /echo HTTP/1.1\r\n\r\n",
		"two hosts":       "GET /echo HTTP/1.1\r\nHost: a.test\r\nHost: b.test\r\n\r\n",
		"no method":       "nonsense\r\n\r\n",
		"chunk size":      "POST /echo HTTP/1.1\r\nHost: x.test\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nabc\r\n0\r\n\r\n",
		"chunk line end":  "POST /echo HTTP/1.1\r\nHost: x.test\r\nTransfer-Encoding: chunked\r\n\r\n3\nabc\r\n0\r\n\r\n",
		"long chunk":      "POST /echo HTTP/1.1\r\nHost: x.test\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nabc\r\n0\r\n\r\n",
	} {
		got := raw(t, text)
		if !strings.HasPrefix(got, "HTTP/1.1 4") && !strings.HasPrefix(got, "HTTP/1.1 501") || strings.Count(got, "HTTP/1.1 ") != 1 {
			t.Errorf("%s: %q", name, got)
		}
	}
	if got := raw(t, "GET / HTTP/1.1\r\nHost: x.test\r\nX: "+strings.Repeat("a", 2<<20+70000)); !strings.HasPrefix(got, "HTTP/1.1 431 ") {
		t.Errorf("long head: %.100q", got)
	}
}

func TestBigHead(t *testing.T) {
	got := raw(t, "GET /big HTTP/1.1\r\nHost: answer.test\r\nConnection: close\r\nX: "+strings.Repeat("a", 3<<19)+"\r\n\r\n")
	if !strings.HasPrefix(got, "HTTP/1.1 418 ") || !strings.HasSuffix(got, "GET /big") {
		t.Errorf("%.100q", got)
	}
}

// A server that has no room for another connection holds only its own requests.
func TestFullServer(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("elsewhere a full backlog refuses at once")
	}
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	path := &syscall.SockaddrUnix{Name: sock + ".full"}
	if err := syscall.Bind(fd, path); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Listen(fd, 1); err != nil {
		t.Fatal(err)
	}
	waiting := 0
	for ; waiting < 10; waiting++ {
		c, _ := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
		syscall.SetNonblock(c, true)
		defer syscall.Close(c)
		if err := syscall.Connect(c, path); err == syscall.EAGAIN {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if waiting == 10 {
		t.Fatal("the backlog never filled")
	}
	ask := func(got chan string) {
		res, err := http.DefaultClient.Do(req("GET", "full.test", "/", nil))
		if err != nil {
			got <- err.Error()
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		got <- string(b)
	}
	began := time.Now()
	first := make(chan string, 1)
	go ask(first)
	time.Sleep(100 * time.Millisecond)
	if _, body := do(t, req("GET", "x.test", "/hints", nil)); body != "after" || time.Since(began) > time.Second {
		t.Error("held another request:", body, time.Since(began))
	}
	if got := <-first; got != "failed full false\n" || time.Since(began) < 1500*time.Millisecond || time.Since(began) > 4*time.Second {
		t.Errorf("%q after %v", got, time.Since(began))
	}
	second := make(chan string, 1)
	go ask(second)
	time.Sleep(400 * time.Millisecond)
	for i := 0; i < waiting; i++ {
		c, _, err := syscall.Accept(fd)
		if err != nil {
			t.Fatal(err)
		}
		syscall.Close(c)
	}
	c, _, err := syscall.Accept(fd)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(c)
	syscall.Write(c, []byte("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nroom"))
	if got := <-second; got != "room" {
		t.Errorf("%q", got)
	}
}

func TestTimeouts(t *testing.T) {
	c, _ := net.Dial("tcp", addr)
	defer c.Close()
	io.WriteString(c, "GET / HT")
	began := time.Now()
	c.SetReadDeadline(began.Add(4 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err != io.EOF || time.Since(began) < time.Second {
		t.Error("half a head:", err, time.Since(began))
	}
}

func TestSlowDecisionsDontHoldOthers(t *testing.T) {
	go http.DefaultClient.Do(req("GET", "slow.test", "/echo", nil))
	time.Sleep(50 * time.Millisecond)
	began := time.Now()
	do(t, req("GET", "answer.test", "/", nil))
	if d := time.Since(began); d > 200*time.Millisecond {
		t.Error(d)
	}
}

func TestManyAtOnce(t *testing.T) {
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 100}}
	var wrong atomic.Int64
	var wg sync.WaitGroup
	began := time.Now()
	for w := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				want := fmt.Sprintf("%d-%d-%s", w, i, strings.Repeat("y", (w*i)%5000))
				r := req("POST", "many.test", "/echo", strings.NewReader(want))
				res, err := client.Do(r)
				if err != nil {
					wrong.Add(1)
					continue
				}
				b, _ := io.ReadAll(res.Body)
				res.Body.Close()
				if string(b) != want {
					wrong.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("5000 requests in %v", time.Since(began))
	if wrong.Load() > 0 {
		t.Error(wrong.Load(), "wrong")
	}
}

var timing = regexp.MustCompile(`^db;dur=1, cache;desc="x", origin;dur=[0-9]+\.0, wake;dur=2\.5$`)

func TestDefaultsAndHidden(t *testing.T) {
	for given, want := range map[string]string{"": "Origin", "Accept": "Accept|Origin", "accept,+origin": "accept, origin", "*": "*"} {
		res, _ := do(t, req("GET", "replied.test", "/two?vary="+given, nil))
		h := res.Header
		if got := strings.Join(h.Values("Vary"), "|"); got != want || strings.Join(h.Values("X-Two"), "|") != "theirs" || h.Get("X-Mine") != "yes" || h.Get("X-Hidden-One") != "" || !timing.MatchString(strings.Join(h.Values("Server-Timing"), "|")) {
			t.Errorf("%q: %v", given, h)
		}
	}
}

// A request decided about later, twice, and one whose client leaves meanwhile.
func TestLater(t *testing.T) {
	start := time.Now()
	res, body := do(t, req("POST", "later.test", "/head", strings.NewReader("x")))
	if took := time.Since(start); res.StatusCode != 200 || took < 200*time.Millisecond || took > 3*time.Second {
		t.Error(res.StatusCode, took, body)
	}
	if res, _ := do(t, req("GET", "h.test", "/head", nil)); res.StatusCode != 200 {
		t.Error(res.StatusCode)
	}
}

// A client that leaves before there is a decision: the program still hears that the request is over, once.
func TestLeavingEarly(t *testing.T) {
	mu.Lock()
	from := len(said)
	mu.Unlock()
	for _, host := range []string{"later.test", "slower.test"} {
		c, _ := net.Dial("tcp", addr)
		io.WriteString(c, "GET /head HTTP/1.1\r\nHost: "+host+"\r\n\r\n")
		c.Close()
	}
	time.Sleep(8 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	later, slower := 0, 0
	for _, s := range said[from:] {
		if strings.HasPrefix(s, "ended later") || strings.HasPrefix(s, "ended found") {
			later++
		}
		if s == "ended slower.test 0 0 0" {
			slower++
		}
	}
	if later != 1 || slower != 1 {
		t.Errorf("%d and %d reports, want 1 of each: %q", later, slower, said[from:])
	}
}
