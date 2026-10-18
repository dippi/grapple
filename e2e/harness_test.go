package e2e

import (
	"bytes"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	loggingpb "cloud.google.com/go/logging/apiv2/loggingpb"
	"google.golang.org/grpc"
)

var grappleBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "grapple-e2e")
	if err != nil {
		panic(err)
	}
	grappleBin = filepath.Join(dir, "grapple")
	if runtime.GOOS == "windows" {
		grappleBin += ".exe"
	}
	build := exec.Command("go", "build", "-o", grappleBin, "github.com/dippi/grapple")
	build.Stdout = os.Stdout
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		os.RemoveAll(dir)
		panic("building grapple: " + err.Error())
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func startFake(t *testing.T) (*fakeLogging, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakeLogging{}
	loggingpb.RegisterLoggingServiceV2Server(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
	})
	return fake, lis.Addr().String()
}

type grappleResult struct {
	stdout   string
	stderr   string
	exitCode int
}

func runGrapple(t *testing.T, endpoint string, args ...string) grappleResult {
	t.Helper()
	return runGrappleIn(t, t.TempDir(), endpoint, args...)
}

func runGrappleIn(t *testing.T, dir, endpoint string, args ...string) grappleResult {
	t.Helper()
	cmd := exec.Command(grappleBin, args...)
	cmd.Dir = dir
	home := t.TempDir()
	cmd.Env = append(scrubbedEnv(), "HOME="+home, "USERPROFILE="+home, "GRAPPLE_ENDPOINT="+endpoint)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	code := 0
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running grapple: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return grappleResult{stdout: stdout.String(), stderr: stderr.String(), exitCode: code}
}

// scrubbedEnv keeps only variables the subprocess needs, so the suite is unaffected
// by the developer's GRAPPLE_*, GOOGLE_*, CLOUDSDK_* and config environment.
func scrubbedEnv() []string {
	keep := map[string]bool{"PATH": true, "TMPDIR": true, "TMP": true, "TEMP": true, "SYSTEMROOT": true}
	out := make([]string, 0, len(keep))
	for _, kv := range os.Environ() {
		if key, _, ok := strings.Cut(kv, "="); ok && keep[strings.ToUpper(key)] {
			out = append(out, kv)
		}
	}
	return out
}
