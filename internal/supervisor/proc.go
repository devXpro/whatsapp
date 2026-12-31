package supervisor

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/devXpro/whatsapp/internal/account"
	"github.com/devXpro/whatsapp/internal/ipc"
)

// maxLogLine is the longest worker log line passed on; longer lines are dropped whole.
const maxLogLine = 8 << 10

// brokenSocketGrace is how long a worker whose socket broke may take to exit before it is killed.
const brokenSocketGrace = 5 * time.Second

// envPassed are the variables of the main process a worker gets (nothing secret, no proxies).
var envPassed = []string{"TZ"}

// workerEnv is the worker's whole environment.
func (s *Supervisor) workerEnv() []string {
	env := []string{}
	for _, k := range envPassed {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	return append(env, s.cfg.Env...)
}

// osProcess is a worker process.
type osProcess struct {
	cmd    *exec.Cmd
	client *ipc.Client
	exited chan struct{}
	info   string
}

func (p *osProcess) Client() *ipc.Client     { return p.client }
func (p *osProcess) Exited() <-chan struct{} { return p.exited }
func (p *osProcess) ExitInfo() string        { return p.info }

func (p *osProcess) Terminate() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	_ = p.client.Close()
}

func (p *osProcess) Kill() { _ = p.cmd.Process.Kill() }

// launchProcess starts this binary as a worker: the socket as fd 3, a minimal environment, the output through the
// log filter, then the params as the socket's first frame.
func (s *Supervisor) launchProcess(params *account.WorkerParams) (process, error) {
	defer clear(params.DataKey)
	fds, err := socketpair()
	if err != nil {
		return nil, err
	}
	parentEnd := os.NewFile(uintptr(fds[0]), "ipc-parent")
	childEnd := os.NewFile(uintptr(fds[1]), "ipc-worker")
	defer func() { _ = childEnd.Close() }()
	conn, err := net.FileConn(parentEnd)
	_ = parentEnd.Close()
	if err != nil {
		return nil, errors.New("supervisor: the worker socket cannot be used")
	}
	logR, logW, err := os.Pipe()
	if err != nil {
		_ = conn.Close()
		return nil, errors.New("supervisor: the worker log pipe cannot be made")
	}

	cmd := exec.Command(s.cfg.Executable, s.cfg.Args...) //nolint:gosec // G204: this binary, fixed arguments
	cmd.Env = s.workerEnv()
	cmd.Stdin = nil
	cmd.Stdout = logW
	cmd.Stderr = logW
	cmd.ExtraFiles = []*os.File{childEnd} // fd 3: WorkerFD
	// Its own process group: a Ctrl-C on the terminal reaches the main process, which stops the workers itself.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = conn.Close()
		_ = logR.Close()
		_ = logW.Close()
		return nil, errors.New("supervisor: the worker cannot be started")
	}
	_ = logW.Close()
	go s.pumpLog(logR)

	p := &osProcess{cmd: cmd, exited: make(chan struct{})}
	go func() {
		err := cmd.Wait()
		p.info = "exit status 0"
		if cmd.ProcessState != nil {
			p.info = cmd.ProcessState.String()
		} else if err != nil {
			p.info = "unknown"
		}
		close(p.exited)
	}()
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	err = ipc.WriteParams(conn, params)
	_ = conn.SetWriteDeadline(time.Time{})
	if err != nil {
		_ = conn.Close()
		_ = cmd.Process.Kill()
		<-p.exited
		return nil, err
	}
	p.client = ipc.NewClient(conn)
	go func() {
		// A worker whose socket broke is of no use and must not linger.
		select {
		case <-p.exited:
		case <-p.client.Done():
			select {
			case <-p.exited:
			case <-time.After(brokenSocketGrace):
				p.Kill()
			}
		}
	}()
	return p, nil
}

// socketpair makes a connected pair of unix stream sockets, both close-on-exec (the child's end is dup'ed onto
// fd 3 without it), so no other worker inherits either end.
func socketpair() ([2]int, error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return [2]int{}, errors.New("supervisor: a socket pair cannot be made")
	}
	syscall.CloseOnExec(fds[0])
	syscall.CloseOnExec(fds[1])
	return [2]int{fds[0], fds[1]}, nil
}

var workerLogMu sync.Mutex

// pumpLog passes a worker's output on to Config.WorkerLog: only lines that are JSON objects of at most
// maxLogLine bytes (the worker's own redacting logger writes those); everything else (a panic's stack trace, a
// library's stray print) is dropped and only counted.
func (s *Supervisor) pumpLog(r io.ReadCloser) {
	defer func() { _ = r.Close() }()
	br := bufio.NewReaderSize(r, maxLogLine+1)
	dropped := 0
	for {
		line, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			dropped++
			for errors.Is(err, bufio.ErrBufferFull) { // skip the rest of the long line
				_, err = br.ReadSlice('\n')
			}
			if err != nil {
				break
			}
			continue
		}
		line = bytes.TrimRight(line, "\r\n")
		switch {
		case isLogLine(line):
			out := make([]byte, 0, len(line)+1)
			out = append(append(out, line...), '\n')
			workerLogMu.Lock()
			_, _ = s.cfg.WorkerLog.Write(out)
			workerLogMu.Unlock()
		case len(bytes.TrimSpace(line)) > 0:
			dropped++
		}
		if err != nil {
			break
		}
	}
	if dropped > 0 {
		s.log.Warn("worker output dropped (not a log line)", zap.Int("lines", dropped))
	}
}

// isLogLine tells whether line (without its newline) is a JSON object short enough to pass on.
func isLogLine(line []byte) bool {
	return len(line) > 1 && len(line) <= maxLogLine && line[0] == '{' && json.Valid(line)
}
