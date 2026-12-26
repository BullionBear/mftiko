//go:build unix

package conform

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/contract/wire/frame"
)

// drainWait is how long the frames of an ended worker are waited for.
const drainWait = 2 * time.Second

// outputMax is how much of a worker's output is kept: enough to look for a leaked secret.
const outputMax = 4 << 20

// Frame is one message from the worker and when it was read.
type Frame struct {
	At time.Time
	*workerv1.WorkerUp
}

// Proc is one worker process with the shim's end of fd 3.
type Proc struct {
	cmd  *exec.Cmd
	ctl  *os.File
	wr   *frame.Writer
	done chan struct{}

	mu     sync.Mutex
	frames []Frame
	output []byte
	code   int
	signal syscall.Signal
	wake   chan struct{} // closed and replaced at every frame and at the exit
}

// Start runs argv with env and nothing else in its environment, as the shim does (PROTOCOL §4.6).
func Start(argv, env []string) (*Proc, error) {
	if len(argv) == 0 || argv[0] == "" {
		return nil, errors.New("conformance: empty worker command")
	}
	fds, err := ctlPair()
	if err != nil {
		return nil, fmt.Errorf("conformance: socketpair: %w", err)
	}
	ours, theirs := os.NewFile(uintptr(fds[0]), "ctl"), os.NewFile(uintptr(fds[1]), "worker-ctl")
	defer theirs.Close()
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = append([]string{"MFTIKO_CTL_FD=3"}, env...)
	cmd.ExtraFiles = []*os.File{theirs} // fd 3
	cmd.SysProcAttr = procAttr()
	output, w, err := os.Pipe()
	if err != nil {
		ours.Close()
		return nil, err
	}
	cmd.Stdout, cmd.Stderr = w, w // both end up in the platform's log files
	err = cmd.Start()
	w.Close()
	if err != nil {
		ours.Close()
		output.Close()
		return nil, fmt.Errorf("conformance: start worker: %w", err)
	}
	p := &Proc{cmd: cmd, ctl: ours, wr: frame.NewWriter(ours), done: make(chan struct{}), wake: make(chan struct{})}
	read := make(chan struct{})
	go func() { p.read(); close(read) }()
	go func() {
		p.drain(output)
		output.Close()
		cmd.Wait() //nolint:errcheck // the state says how it ended
		// What the worker sent last may still be in the socket. A child it left behind can hold the socket open.
		select {
		case <-read:
		case <-time.After(drainWait):
		}
		p.mu.Lock()
		st := cmd.ProcessState.Sys().(syscall.WaitStatus)
		p.code = st.ExitStatus()
		if st.Signaled() {
			p.signal = st.Signal()
		}
		p.kick()
		p.mu.Unlock()
		close(p.done)
	}()
	return p, nil
}

func (p *Proc) kick() { close(p.wake); p.wake = make(chan struct{}) }

func (p *Proc) read() {
	rd := frame.NewReader(bufio.NewReader(p.ctl))
	for {
		m := &workerv1.WorkerUp{}
		if err := rd.Read(m); err != nil {
			return
		}
		p.mu.Lock()
		p.frames = append(p.frames, Frame{At: time.Now(), WorkerUp: m})
		p.kick()
		p.mu.Unlock()
	}
}

func (p *Proc) drain(r io.Reader) {
	buf := make([]byte, 4096)
	for {
		n, err := r.Read(buf)
		p.mu.Lock()
		p.output = append(p.output, buf[:min(n, outputMax-len(p.output))]...)
		p.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// PID is the worker's.
func (p *Proc) PID() int { return p.cmd.Process.Pid }

// Send writes one message to the worker.
func (p *Proc) Send(m *workerv1.WorkerDown) error { return p.wr.Write(m) }

// Frames is what the worker has sent so far.
func (p *Proc) Frames() []Frame {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.frames[:len(p.frames):len(p.frames)]
}

// Output is what the worker has written to stdout and stderr.
func (p *Proc) Output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return string(p.output)
}

// Exited reports whether the process has ended, with its exit code and the signal that ended it.
func (p *Proc) Exited() (code int, sig syscall.Signal, ok bool) {
	select {
	case <-p.done:
		return p.code, p.signal, true
	default:
		return 0, 0, false
	}
}

// Find waits up to d for the first frame that ok takes. It returns early when the process ends.
func (p *Proc) Find(d time.Duration, ok func(Frame) bool) (Frame, bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	seen := 0
	for {
		p.mu.Lock()
		frames, wake := p.frames, p.wake
		p.mu.Unlock()
		for ; seen < len(frames); seen++ {
			if ok(frames[seen]) {
				return frames[seen], true
			}
		}
		select {
		case <-wake:
		case <-p.done:
			p.mu.Lock()
			more := len(p.frames) > seen
			p.mu.Unlock()
			if !more {
				return Frame{}, false
			}
		case <-timer.C:
			return Frame{}, false
		}
	}
}

// Wait waits up to d for the process to end.
func (p *Proc) Wait(d time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(d):
		return false
	}
}

// Signal sends sig to the worker.
func (p *Proc) Signal(sig syscall.Signal) error { return p.cmd.Process.Signal(sig) }

// CloseCtl closes the shim's end of fd 3: the worker reads EOF, as when its shim has died.
func (p *Proc) CloseCtl() { syscall.Shutdown(int(p.ctl.Fd()), syscall.SHUT_RDWR) } //nolint:errcheck // gone already

// Kill ends the process and frees fd 3.
func (p *Proc) Kill() {
	syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL) //nolint:errcheck // gone already
	<-p.done
	p.ctl.Close()
}

// Ending checks how a worker that was asked to end did it: Exiting with outcome, then Stopped, then the exit code
// that goes with it (PROTOCOL §5.3). completed is Stopped.on_stop_completed. "" is right.
func (p *Proc) Ending(outcome commonv1.Outcome, completed bool, code int) string {
	exiting, stopped := -1, -1
	for i, f := range p.Frames() {
		if e := f.GetExiting(); e != nil && exiting < 0 {
			if exiting = i; e.GetOutcome() != outcome {
				return fmt.Sprintf("Exiting has %s (%q), want %s", e.GetOutcome(), e.GetReason(), outcome)
			}
		}
		if s := f.GetStopped(); s != nil && stopped < 0 {
			if stopped = i; s.GetOnStopCompleted() != completed {
				return fmt.Sprintf("Stopped.on_stop_completed is %v, want %v", s.GetOnStopCompleted(), completed)
			}
		}
	}
	got, sig, ended := p.Exited()
	switch {
	case !ended:
		return "the process is still running"
	case exiting < 0:
		return "no Exiting before the process ended"
	case stopped < 0:
		return "no Stopped before the process ended"
	case stopped < exiting:
		return "Stopped came before Exiting"
	case sig != 0:
		return fmt.Sprintf("ended by signal %s", sig)
	case got != code:
		return fmt.Sprintf("exit code %d, want %d", got, code)
	}
	return ""
}

// Silence says when the worker went without a Beat for longer than most, from Hello until now or its end. "" is right.
func (p *Proc) Silence(most time.Duration) string {
	var last time.Time
	n, worst := 0, time.Duration(0)
	_, _, gone := p.Exited()
	for _, f := range p.Frames() {
		switch {
		case f.GetHello() != nil:
			last = f.At
		case f.GetBeat() != nil, f.GetExiting() != nil:
			worst = max(worst, f.At.Sub(last))
			last = f.At
			n++
		}
	}
	if !gone {
		worst = max(worst, time.Since(last))
	}
	switch {
	case n == 0:
		return "no Beat"
	case worst > most:
		return fmt.Sprintf("%s without a Beat", worst.Round(time.Millisecond))
	}
	return ""
}

// Leaks says whether one of secrets is in the worker's output, which ends up in the platform's log files.
func (p *Proc) Leaks(secrets []string) string {
	log := p.Output()
	for _, x := range secrets {
		if len(x) > 3 && strings.Contains(log, x) {
			return "the worker's output has a credential from Init"
		}
	}
	return ""
}

// Tail is the end of the worker's output, for the detail of a failure.
func (p *Proc) Tail() string {
	s := p.Output()
	if len(s) > 400 {
		s = "…" + s[len(s)-400:]
	}
	return s
}

// Decode is proto.Unmarshal into a new message.
func Decode[T any, M interface {
	*T
	proto.Message
}](b []byte) (*T, error) {
	m := M(new(T))
	if err := proto.Unmarshal(b, m); err != nil {
		return nil, err
	}
	return (*T)(m), nil
}
