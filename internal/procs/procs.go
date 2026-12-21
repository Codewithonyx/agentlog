// Package procs starts and kills the server and worker processes that the
// chaos test and the crash-cost study run, and hosts small in-process HTTP
// services on free local ports.
package procs

import (
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
)

// Proc is one child process that can be killed and started again.
type Proc struct {
	mu   sync.Mutex
	cmd  *exec.Cmd
	Args []string
	Log  string // stdout and stderr are appended here
}

func (p *Proc) Start(bin string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, err := os.OpenFile(p.Log, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(bin, p.Args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		return err
	}
	p.cmd = cmd
	go func() { cmd.Wait(); f.Close() }()
	return nil
}

// Kill is SIGKILL on Unix and TerminateProcess on Windows: no cleanup runs.
func (p *Proc) Kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil && p.cmd.Process != nil {
		p.cmd.Process.Kill()
		p.cmd.Process.Wait()
	}
}

// Listen serves h on a free local port and returns its URL and a stop function.
func Listen(h http.Handler) (string, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	return "http://" + ln.Addr().String(), func() { srv.Close() }, nil
}

// FreePort returns a local address that was free a moment ago.
func FreePort() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}
