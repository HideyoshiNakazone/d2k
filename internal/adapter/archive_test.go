package adapter

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/httpstream/spdy"

	"github.com/portainer/d2k/internal/errdefs"
)

type file struct {
	name, content string
	mode          int64
	kind          byte
}

func archive(t *testing.T, files ...file) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, f := range files {
		kind := f.kind
		if kind == 0 {
			kind = tar.TypeReg
		}
		if err := w.WriteHeader(&tar.Header{Name: f.name, Mode: f.mode, Size: int64(len(f.content)), Typeflag: kind}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(f.content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return &b
}

// Compose writes secrets and configs from `environment` and `content` into
// the container before starting it, one archive per file.
func TestCopyToContainer(t *testing.T) {
	a, client := newTestAdapter(t)
	ctx := context.Background()
	id, _, err := a.CreateContainer(ctx, RunOptions{Name: "web", Image: "nginx"})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CopyToContainer(ctx, id, "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	if err := a.CopyToContainer(ctx, "web", "/etc", archive(t, file{name: "app/app.conf", content: "a=1", mode: 0o444})); err != nil {
		t.Fatal(err)
	}
	// Compose uploads again before every start.
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/run/secrets/pw", content: "changed", mode: 0o400})); err != nil {
		t.Fatal(err)
	}

	d, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "web", metav1.GetOptions{})
	pod := d.Spec.Template.Spec
	var source *corev1.SecretVolumeSource
	for _, v := range pod.Volumes {
		if v.Secret != nil {
			source = v.Secret
		}
	}
	if source == nil {
		t.Fatalf("volumes = %+v, want a Secret volume", pod.Volumes)
	}
	secret, err := client.CoreV1().Secrets(testNamespace).Get(ctx, source.SecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].UID != d.UID {
		t.Errorf("owners = %+v, want the container's Deployment", secret.OwnerReferences)
	}

	files := map[string]string{}
	modes := map[string]int32{}
	for _, m := range pod.Containers[0].VolumeMounts {
		if !m.ReadOnly {
			t.Errorf("mount %s is writable", m.MountPath)
		}
		files[m.MountPath] = string(secret.Data[m.SubPath])
		for _, item := range source.Items {
			if item.Path == m.SubPath && item.Mode != nil {
				modes[m.MountPath] = *item.Mode
			}
		}
	}
	if len(files) != 2 || files["/run/secrets/pw"] != "changed" || files["/etc/app/app.conf"] != "a=1" {
		t.Errorf("files = %v", files)
	}
	if modes["/run/secrets/pw"] != 0o400 || modes["/etc/app/app.conf"] != 0o444 {
		t.Errorf("modes = %v", modes)
	}
}

func TestCopyToContainerRefuses(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()
	if _, _, err := a.CreateContainer(ctx, RunOptions{Name: "web", Image: "nginx"}); err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		files []file
		want  func(error) bool
	}{
		"a symlink":          {[]file{{name: "/link", kind: tar.TypeSymlink}}, errdefs.IsInvalidParameter},
		"more than a Secret": {[]file{{name: "/big", content: strings.Repeat("x", 1<<20+1)}}, errdefs.IsInvalidParameter},
	} {
		if err := a.CopyToContainer(ctx, "web", "/", archive(t, tt.files...)); !tt.want(err) {
			t.Errorf("copy of %s = %v", name, err)
		}
	}

	if err := a.CopyToContainer(ctx, "web", "/etc", archive(t, file{name: "../x", content: "x"})); !errdefs.IsInvalidParameter(err) {
		t.Errorf("copy of a path outside the destination = %v, want invalid parameter", err)
	}
	if err := a.CopyToContainer(ctx, "nope", "/", archive(t, file{name: "/x"})); !errdefs.IsNotFound(err) {
		t.Errorf("copy into a missing container = %v, want not found", err)
	}
}

// The Secret of a container's copied files is the container's own: a
// Secret of that name that another workload owns is left alone, and one
// left by a removed container of the same name is replaced, not added to.
func TestCopyToContainerSecretIsTheContainers(t *testing.T) {
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "web-files", Namespace: testNamespace},
		Data: map[string][]byte{"password": []byte("theirs")}}
	stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "api-files", Namespace: testNamespace,
		Labels:          map[string]string{"d2k.portainer.io/managed-by": "d2k"},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "api", UID: "removed-container"}}},
		Data: map[string][]byte{"file-old": []byte("old")}}
	a, client := newTestAdapter(t, foreign, stale)
	ctx := context.Background()

	mustCreate(t, a, RunOptions{Name: "web", Image: "nginx"})
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); !errdefs.IsConflict(err) {
		t.Errorf("copy with another workload's Secret web-files = %v, want conflict", err)
	}
	if s, _ := client.CoreV1().Secrets(testNamespace).Get(ctx, "web-files", metav1.GetOptions{}); len(s.Data) != 1 || string(s.Data["password"]) != "theirs" {
		t.Errorf("Secret web-files = %v, want it unchanged", s.Data)
	}

	mustCreate(t, a, RunOptions{Name: "api", Image: "nginx"})
	if err := a.CopyToContainer(ctx, "api", "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	d, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "api", metav1.GetOptions{})
	s, _ := client.CoreV1().Secrets(testNamespace).Get(ctx, "api-files", metav1.GetOptions{})
	if len(s.OwnerReferences) != 1 || s.OwnerReferences[0].UID != d.UID {
		t.Errorf("owners of api-files = %+v, want the new container's Deployment only: the old owner is gone and the garbage collector would delete it", s.OwnerReferences)
	}
	if _, ok := s.Data["file-old"]; ok || len(s.Data) != 1 {
		t.Errorf("api-files data keys = %d, want the new container's file only", len(s.Data))
	}
}

func TestCopyToContainerLeavesSwarmSecrets(t *testing.T) {
	swarmSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-files", Namespace: testNamespace,
		Labels: map[string]string{"d2k.portainer.io/managed-by": "d2k", "d2k.portainer.io/swarm-managed-by": "d2k"}},
		Data: map[string][]byte{"db-files": []byte("swarm secret")}}
	a, client := newTestAdapter(t, swarmSecret)
	ctx := context.Background()

	mustCreate(t, a, RunOptions{Name: "db", Image: "postgres"})
	if err := a.CopyToContainer(ctx, "db", "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); !errdefs.IsConflict(err) {
		t.Errorf("copy with the Swarm secret db-files = %v, want conflict", err)
	}
	s, _ := client.CoreV1().Secrets(testNamespace).Get(ctx, "db-files", metav1.GetOptions{})
	if len(s.OwnerReferences) != 0 || len(s.Data) != 1 || string(s.Data["db-files"]) != "swarm secret" {
		t.Errorf("Secret db-files = owners %+v, data %v, want it unchanged: removing the container would delete it", s.OwnerReferences, s.Data)
	}
}

// An archive's files are refused once they hold more than d2k can store in
// total, as they are read: a request can't make d2k hold an archive's whole
// content, however many entries it has.
func TestReadArchiveStopsAtTheTotalLimit(t *testing.T) {
	r, w := io.Pipe()
	written := make(chan int, 1)
	go func() {
		tw := tar.NewWriter(w)
		n := 0
		defer func() { written <- n }()
		for ; n < 64; n++ {
			content := bytes.Repeat([]byte("x"), 512<<10)
			if tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("/f%d", n), Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg}) != nil {
				return
			}
			if _, err := tw.Write(content); err != nil {
				return
			}
		}
		_ = tw.Close()
		_ = w.Close()
	}()

	_, err := readArchive("/", r)
	_ = r.CloseWithError(io.ErrClosedPipe)
	if !errdefs.IsInvalidParameter(err) {
		t.Fatalf("readArchive() error = %v, want invalid parameter", err)
	}
	if n := <-written; n > 4 {
		t.Errorf("read %d entries of 512 KiB before refusing, want it to stop past 1 MiB", n)
	}
}

// newLocalExecAdapter returns an adapter with a running container "web",
// whose execs run on this machine; newLocalExecAdapterFor names it.
func newLocalExecAdapter(t *testing.T) *KubernetesDockerAdapter {
	t.Helper()
	return newLocalExecAdapterFor(t, "web")
}

func newLocalExecAdapterFor(t *testing.T, name string) *KubernetesDockerAdapter {
	t.Helper()
	a, client := newExecAdapterFor(t, serveExecLocally)
	ctx := context.Background()
	mustCreate(t, a, RunOptions{Name: name, Image: "nginx", RestartPolicy: "always"})
	if err := a.StartContainer(ctx, name); err != nil {
		t.Fatal(err)
	}
	deployment, err := a.resolveDeploymentName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Pods(testNamespace).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-1", Namespace: testNamespace, Labels: map[string]string{"app": deployment, "d2k.portainer.io/managed-by": "d2k"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return a
}

// serveExecLocally serves a pod exec request as the kubelet does, over SPDY
// with version 4 of the remote command protocol.
func serveExecLocally(w http.ResponseWriter, r *http.Request) {
	if _, err := httpstream.Handshake(r, w, []string{"v4.channel.k8s.io"}); err != nil {
		return
	}
	q := r.URL.Query()
	want := 1
	for _, s := range []string{"stdin", "stdout", "stderr"} {
		if q.Get(s) == "true" {
			want++
		}
	}
	type accepted struct {
		httpstream.Stream
		replied <-chan struct{}
	}
	incoming := make(chan accepted, want)
	conn := spdy.NewResponseUpgrader().UpgradeResponse(w, r, func(s httpstream.Stream, replied <-chan struct{}) error {
		incoming <- accepted{s, replied}
		return nil
	})
	if conn == nil {
		return
	}
	defer func() { _ = conn.Close() }()
	streams := map[string]httpstream.Stream{}
	for range want {
		select {
		case s := <-incoming:
			<-s.replied
			streams[s.Headers().Get(corev1.StreamType)] = s
		case <-time.After(10 * time.Second):
			return
		}
	}

	command := q["command"]
	cmd := exec.Command(command[0], command[1:]...)
	if s := streams[corev1.StreamTypeStdout]; s != nil {
		cmd.Stdout = s
	}
	if s := streams[corev1.StreamTypeStderr]; s != nil {
		cmd.Stderr = s
	}
	if s := streams[corev1.StreamTypeStdin]; s != nil {
		in, err := cmd.StdinPipe()
		if err != nil {
			return
		}
		go func() {
			_, _ = io.Copy(in, s)
			_ = in.Close()
		}()
	}
	status := metav1.Status{Status: metav1.StatusSuccess}
	var exit *exec.ExitError
	switch err := cmd.Run(); {
	case errors.As(err, &exit):
		status = metav1.Status{Status: metav1.StatusFailure, Reason: "NonZeroExitCode", Message: err.Error(), Details: &metav1.StatusDetails{
			Causes: []metav1.StatusCause{{Type: "ExitCode", Message: strconv.Itoa(exit.ExitCode())}},
		}}
	case err != nil:
		status = metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonInternalError, Message: err.Error()}
	}
	_ = json.NewEncoder(streams[corev1.StreamTypeError]).Encode(status)
	for _, s := range streams {
		_ = s.Close()
	}
	select {
	case <-conn.CloseChan():
	case <-time.After(10 * time.Second):
	}
}

// tarOf writes an archive whose entries belong to the user running the
// tests, who may be root, so that they are extracted alike.
func tarOf(t *testing.T, headers []tar.Header, contents map[string]string) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, h := range headers {
		h.Uid, h.Gid, h.Size = os.Getuid(), os.Getgid(), int64(len(contents[h.Name]))
		if err := w.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, contents[h.Name]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return &b
}

func TestCopyToRunningContainer(t *testing.T) {
	a := newLocalExecAdapter(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "envs.txt"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("d/", 80) + strings.Repeat("n", 120)
	big := strings.Repeat("x", 3<<20)
	contents := map[string]string{"/workflow/event.json": "{}", "envs.txt": "A=1", long: "long", "big": big}
	err := a.CopyToContainer(context.Background(), "web", dir, tarOf(t, []tar.Header{
		{Name: "./", Typeflag: tar.TypeDir, Mode: 0o700},
		{Name: "/workflow/event.json", Typeflag: tar.TypeReg, Mode: 0o644, Uname: "d2k-nobody", Gname: "d2k-nobody"},
		{Name: "envs.txt", Typeflag: tar.TypeReg, Mode: 0o666},
		{Name: "empty/", Typeflag: tar.TypeDir, Mode: 0o750},
		{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "envs.txt"},
		{Name: "hard", Typeflag: tar.TypeLink, Linkname: "envs.txt"},
		{Name: long, Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: "big", Typeflag: tar.TypeReg, Mode: 0o755},
	}, contents))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"workflow/event.json": "{}", "envs.txt": "A=1", "link": "A=1", "hard": "A=1", long: "long", "big": big} {
		if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(got) != want {
			t.Errorf("%.20s holds %d bytes, %v; want %d", name, len(got), err, len(want))
		}
	}
	for name, want := range map[string]os.FileMode{"envs.txt": 0o666, "big": 0o755, "empty": 0o750} {
		if fi, err := os.Stat(filepath.Join(dir, name)); err != nil || fi.Mode().Perm() != want {
			t.Errorf("%s: mode %v, %v; want %v", name, fi, err, want)
		}
	}
	if target, err := os.Readlink(filepath.Join(dir, "link")); err != nil || target != "envs.txt" {
		t.Errorf("link = %q, %v", target, err)
	}
}

// The Deployment of a container with a long name, as a Gitea runner's are, has
// another name than the container.
func TestCopyWithARunningContainersLongName(t *testing.T) {
	name := "GITEA-ACTIONS-TASK-" + strings.Repeat("x", 100)
	a := newLocalExecAdapterFor(t, name)
	dir := t.TempDir()
	if err := a.CopyToContainer(context.Background(), name, dir, tarOf(t, []tar.Header{{Name: "f", Typeflag: tar.TypeReg, Mode: 0o644}}, nil)); err != nil {
		t.Fatal(err)
	}
	archive, _, err := a.CopyFromContainer(context.Background(), name, dir+"/f")
	if err != nil {
		t.Fatal(err)
	}
	_ = archive.Close()
}

func TestCopyToRunningContainerRefuses(t *testing.T) {
	a := newLocalExecAdapter(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	valid := func() *bytes.Buffer {
		return tarOf(t, []tar.Header{{Name: "x", Typeflag: tar.TypeReg, Mode: 0o644}}, map[string]string{"x": strings.Repeat("x", 1<<20)})
	}
	cut := valid()
	cut.Truncate(1 << 19)
	for name, tt := range map[string]struct {
		dir     string
		archive io.Reader
		want    func(error) bool
	}{
		"a missing directory":            {dir + "/nope", valid(), errdefs.IsNotFound},
		"a file as the directory":        {file, valid(), errdefs.IsInvalidParameter},
		"a path outside the destination": {dir, tarOf(t, []tar.Header{{Name: "../x", Typeflag: tar.TypeReg}}, nil), errdefs.IsInvalidParameter},
		"a hard link outside it":         {dir, tarOf(t, []tar.Header{{Name: "x", Typeflag: tar.TypeLink, Linkname: "../x"}}, nil), errdefs.IsInvalidParameter},
		"an archive cut short":           {dir, cut, errdefs.IsInvalidParameter},
		"what is no archive":             {dir, strings.NewReader(strings.Repeat("no", 1024)), errdefs.IsInvalidParameter},
	} {
		if err := a.CopyToContainer(context.Background(), "web", tt.dir, tt.archive); !tt.want(err) {
			t.Errorf("copy of %s = %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "x")); err == nil {
		t.Error("an archive wrote outside the destination")
	}
}

func TestCopyFromContainer(t *testing.T) {
	a := newLocalExecAdapter(t)
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("y", 3<<20)
	for name, content := range map[string]string{"envs.txt": "A=1", "-dash": "d", "sub/big": big, "empty": ""} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("envs.txt", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		src   string
		stat  container.PathStat
		files map[string]string
	}{
		{"/envs.txt", container.PathStat{Name: "envs.txt", Size: 3, Mode: 0o640}, map[string]string{"envs.txt": "A=1"}},
		{"/empty", container.PathStat{Name: "empty", Mode: 0o640}, map[string]string{"empty": ""}},
		{"/-dash", container.PathStat{Name: "-dash", Size: 1, Mode: 0o640}, map[string]string{"-dash": "d"}},
		{"/link", container.PathStat{Name: "link", Mode: os.ModeSymlink | 0o777, LinkTarget: "envs.txt"}, map[string]string{"link": ""}},
		{"/sub", container.PathStat{Name: "sub", Mode: os.ModeDir | 0o755}, map[string]string{"sub/": "", "sub/big": big}},
		{"/sub/", container.PathStat{Name: "sub", Mode: os.ModeDir | 0o755}, map[string]string{"sub/": "", "sub/big": big}},
		{"/sub/.", container.PathStat{Name: ".", Mode: os.ModeDir | 0o755}, map[string]string{"./": "", "./big": big}},
	} {
		archive, stat, err := a.CopyFromContainer(context.Background(), "web", dir+tt.src)
		if err != nil {
			t.Errorf("copy of %s = %v", tt.src, err)
			continue
		}
		if stat.Mtime.IsZero() {
			t.Errorf("stat of %s has no mtime", tt.src)
		}
		if stat.Mtime = (time.Time{}); stat != tt.stat {
			t.Errorf("stat of %s = %+v, want %+v", tt.src, stat, tt.stat)
		}
		files := map[string]string{}
		tr := tar.NewReader(archive)
		for {
			h, err := tr.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("archive of %s: %v", tt.src, err)
			}
			content, err := io.ReadAll(tr)
			if err != nil {
				t.Fatalf("archive of %s: %v", tt.src, err)
			}
			files[h.Name] = string(content)
		}
		if err := archive.Close(); err != nil {
			t.Error(err)
		}
		if len(files) != len(tt.files) {
			t.Errorf("archive of %s holds %d entries, want %d", tt.src, len(files), len(tt.files))
		}
		for name, want := range tt.files {
			if got, ok := files[name]; !ok || got != want {
				t.Errorf("archive of %s: %s holds %d bytes (present: %v), want %d", tt.src, name, len(got), ok, len(want))
			}
		}
	}

	if _, _, err := a.CopyFromContainer(context.Background(), "web", dir+"/nope"); !errdefs.IsNotFound(err) {
		t.Errorf("copy of a missing file = %v, want not found", err)
	}
	if _, _, err := a.CopyFromContainer(context.Background(), "web", dir+"/nope/nope"); !errdefs.IsNotFound(err) {
		t.Errorf("copy from a missing directory = %v, want not found", err)
	}
}

// A copy that fails once the archive has begun must not look complete.
func TestCopyFromContainerReportsALateFailure(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads every file")
	}
	a := newLocalExecAdapter(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secret"), []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	archive, _, err := a.CopyFromContainer(context.Background(), "web", dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = archive.Close() }()
	if _, err := io.Copy(io.Discard, archive); !errdefs.IsForbidden(err) {
		t.Errorf("reading the archive = %v, want forbidden", err)
	}
}

func TestCopyWithoutTarInTheImage(t *testing.T) {
	a := newLocalExecAdapter(t)
	t.Setenv("PATH", t.TempDir())
	if err := a.CopyToContainer(context.Background(), "web", "/tmp", tarOf(t, nil, nil)); !errdefs.IsNotImplemented(err) {
		t.Errorf("copy into a container without tar = %v, want not implemented", err)
	}
	if _, _, err := a.CopyFromContainer(context.Background(), "web", "/etc"); !errdefs.IsNotImplemented(err) {
		t.Errorf("copy from a container without tar = %v, want not implemented", err)
	}
}

// The exec client copies with io.Copy, which prefers a ReadFrom to Write.
func TestLimitedBufferLimitsACopy(t *testing.T) {
	var b limitedBuffer
	if n, err := io.Copy(&b, strings.NewReader(strings.Repeat("x", 1<<20))); err != nil || n != 1<<20 {
		t.Errorf("copy = %d, %v; want all of it taken", n, err)
	}
	if b.buf.Len() != 4096 {
		t.Errorf("buffer holds %d bytes, want 4096", b.buf.Len())
	}
}
