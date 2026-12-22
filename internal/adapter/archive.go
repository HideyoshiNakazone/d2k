package adapter

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

// maxCopiedBytes is the most a container's copied files may hold in total:
// the size limit of the Kubernetes Secret that stores them.
const maxCopiedBytes = 1 << 20

var errCopiedTooLarge = errdefs.InvalidParameter(fmt.Errorf("files copied into a container are limited to 1 MiB in total by d2k (the size of a Kubernetes Secret)"))

// copiedFilesVolume is the pod volume of a container's copied files.
const copiedFilesVolume = "copied-files"

// CopyToContainer writes a tar archive into a container under dir, as
// `docker cp` and compose (for secrets and configs) do. A running container
// extracts it (extractInContainer). Before that, only regular files can be
// copied: they are kept in a Secret owned by the container's Deployment and
// mounted read-only at their paths, with their modes; their owners are not
// kept.
func (a *KubernetesDockerAdapter) CopyToContainer(ctx context.Context, nameOrID, dir string, archive io.Reader) error {
	name, err := a.resolveDeploymentName(ctx, nameOrID)
	if err != nil {
		return err
	}
	d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, name, metav1GetOptions())
	if err != nil {
		return fmt.Errorf("unable to get deployment %q: %w", name, err)
	}
	started := replicasOf(d) > 0
	if runsAsPod(*d) {
		pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, podsOf(name))
		if err != nil {
			return fmt.Errorf("unable to list the pods of %q: %w", name, err)
		}
		started = slices.ContainsFunc(pods.Items, func(p corev1.Pod) bool { return p.DeletionTimestamp == nil && !podEnded(p) })
	}
	if started {
		return a.extractInContainer(ctx, nameOrID, dir, archive)
	}

	files, err := readArchive(dir, archive)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return nil
	}

	secret, err := a.storeCopiedFiles(ctx, d, files)
	if err != nil {
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, name, metav1GetOptions())
		if err != nil {
			return err
		}
		mountCopiedFiles(&d.Spec.Template.Spec, secret, files)
		_, err = a.client.AppsV1().Deployments(a.namespace).Update(ctx, d, metav1.UpdateOptions{})
		return err
	})
}

// copiedFile is a file of an archive, at its path in the container.
type copiedFile struct {
	target  string
	mode    int32
	content []byte
}

// key is the file's key in the Secret, which allows only [-._a-zA-Z0-9].
func (f copiedFile) key() string {
	sum := sha256.Sum256([]byte(f.target))
	return "file-" + hex.EncodeToString(sum[:8])
}

// readArchive reads the regular files of a tar archive, which may be
// gzip-compressed, as the Engine API allows. Directories are implied by the
// files' paths; other entries cannot be stored in a Secret.
func readArchive(dir string, archive io.Reader) ([]copiedFile, error) {
	archive, err := decompressed(archive)
	if err != nil {
		return nil, err
	}

	dir = path.Clean("/" + dir)
	var files []copiedFile
	// The files are held in memory until they are stored: they are refused
	// as soon as they hold more than d2k can store, as they are read.
	total := 0
	tr := tar.NewReader(archive)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return files, nil
		}
		if err != nil {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
		}
		target := path.Join(dir, h.Name)
		if !strings.HasPrefix(path.Join(dir, h.Name, "x"), strings.TrimSuffix(dir, "/")+"/") {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %q is outside %s", h.Name, dir))
		}
		switch h.Typeflag {
		case tar.TypeDir:
			continue
		case tar.TypeReg:
		default:
			return nil, errdefs.InvalidParameter(fmt.Errorf("%q is not a regular file: d2k copies regular files only", h.Name))
		}
		content, err := io.ReadAll(io.LimitReader(tr, int64(maxCopiedBytes-total+1)))
		if err != nil {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
		}
		if total += len(content); total > maxCopiedBytes {
			return nil, errCopiedTooLarge
		}
		files = append(files, copiedFile{target: target, mode: int32(h.Mode & 0o777), content: content})
	}
}

// decompressed returns the tar stream of an archive, which may be
// gzip-compressed, as the Engine API allows.
func decompressed(archive io.Reader) (io.Reader, error) {
	r := bufio.NewReader(archive)
	if magic, _ := r.Peek(2); len(magic) != 2 || magic[0] != 0x1f || magic[1] != 0x8b {
		return r, nil
	}
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
	}
	return gz, nil
}

// storeCopiedFiles adds files to the Secret of the container's copied files.
func (a *KubernetesDockerAdapter) storeCopiedFiles(ctx context.Context, d *appsv1.Deployment, files []copiedFile) (string, error) {
	name := d.Name + "-files"
	secrets := a.client.CoreV1().Secrets(a.namespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret, err := secrets.Get(ctx, name, metav1GetOptions())
		create := apierrors.IsNotFound(err)
		owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID}
		switch {
		case create:
			secret = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: a.namespace,
				Labels:          map[string]string{types.LabelManagedBy: types.LabelManagedByValue},
				OwnerReferences: []metav1.OwnerReference{owner},
			}}
		case err != nil:
			return err
		case secret.Labels[types.LabelManagedBy] != types.LabelManagedByValue:
			return errdefs.Conflict(fmt.Errorf("secret %q, needed for the files copied into the container, is not d2k's", name))
		case len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].Kind != "Deployment" || secret.OwnerReferences[0].Name != d.Name:
			return errdefs.Conflict(fmt.Errorf("secret %q, needed for the files copied into the container, is not the container's", name))
		case secret.OwnerReferences[0].UID != d.UID:
			// Left by a removed container of the same name, whose owner is
			// gone: the garbage collector deletes it.
			secret.OwnerReferences, secret.Data = []metav1.OwnerReference{owner}, nil
		}
		if secret.Data == nil {
			secret.Data = map[string][]byte{}
		}
		for _, f := range files {
			secret.Data[f.key()] = f.content
		}
		size := 0
		for _, v := range secret.Data {
			size += len(v)
		}
		if size > maxCopiedBytes {
			return errCopiedTooLarge
		}
		if create {
			_, err = secrets.Create(ctx, secret, metav1.CreateOptions{})
		} else {
			_, err = secrets.Update(ctx, secret, metav1.UpdateOptions{})
		}
		return err
	})
	if err != nil && !errdefs.IsInvalidParameter(err) {
		err = fmt.Errorf("unable to store the copied files: %w", err)
	}
	return name, err
}

// mountCopiedFiles mounts each file of the Secret read-only at its path.
func mountCopiedFiles(pod *corev1.PodSpec, secret string, files []copiedFile) {
	i := slices.IndexFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == copiedFilesVolume })
	if i < 0 {
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: copiedFilesVolume, VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: secret},
		}})
		i = len(pod.Volumes) - 1
	}
	source := pod.Volumes[i].Secret
	c := &pod.Containers[0]
	for _, f := range files {
		mode := f.mode
		item := corev1.KeyToPath{Key: f.key(), Path: f.key(), Mode: &mode}
		if j := slices.IndexFunc(source.Items, func(k corev1.KeyToPath) bool { return k.Key == item.Key }); j >= 0 {
			source.Items[j] = item
		} else {
			source.Items = append(source.Items, item)
		}
		if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.MountPath == f.target }) {
			c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: copiedFilesVolume, MountPath: f.target, SubPath: f.key(), ReadOnly: true})
		}
	}
}

// extractInContainer extracts a tar archive under dir with the tar of the
// running container, as `kubectl cp` does. The files belong to this run of
// the container: outside its volumes, they are lost with its pod.
func (a *KubernetesDockerAdapter) extractInContainer(ctx context.Context, nameOrID, dir string, archive io.Reader) error {
	dir = path.Clean("/" + dir)
	pr, pw := io.Pipe()
	normalized := make(chan error, 1)
	go func() {
		err := normalizeArchive(pw, archive)
		_ = pw.CloseWithError(err)
		normalized <- err
	}()

	err := a.runTar(ctx, nameOrID, dir, []string{"-xpf", "-", "-C", dir}, pr, nil)
	_ = pr.Close()
	// Wait: archive is a request's body, not to be read once it is answered.
	// tar sees an invalid archive only as one cut short, so that error wins.
	if invalid := <-normalized; errdefs.IsInvalidParameter(invalid) {
		return invalid
	}
	return err
}

// normalizeArchive rewrites a tar archive so that both GNU and busybox tar
// extract it as Docker does: in the GNU format, as busybox ignores the long
// names of PAX archives, and without user and group names, which tar would
// prefer to the numeric owners.
func normalizeArchive(w io.Writer, archive io.Reader) error {
	archive, err := decompressed(archive)
	if err != nil {
		return err
	}
	tr, tw := tar.NewReader(archive), tar.NewWriter(w)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return tw.Close()
		}
		if err != nil {
			return errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
		}
		if h.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		name, err := archivePath(h.Name)
		if err != nil {
			return err
		}
		if name == "." {
			// The destination itself, whose mode and owner Docker keeps.
			continue
		}
		out := &tar.Header{
			Format: tar.FormatGNU, Typeflag: h.Typeflag, Name: name, Linkname: h.Linkname,
			Size: h.Size, Mode: h.Mode, Uid: h.Uid, Gid: h.Gid, ModTime: h.ModTime,
			Devmajor: h.Devmajor, Devminor: h.Devminor,
		}
		switch h.Typeflag {
		case tar.TypeDir:
			out.Name += "/"
		case tar.TypeLink:
			if out.Linkname, err = archivePath(h.Linkname); err != nil {
				return err
			}
		case tar.TypeGNUSparse:
			// The reader fills the holes in.
			out.Typeflag = tar.TypeReg
		}
		if err := tw.WriteHeader(out); err != nil {
			return errOrInvalid(err)
		}
		if _, err := io.Copy(tw, tr); err != nil {
			return errOrInvalid(err)
		}
	}
}

// errOrInvalid marks err as an invalid archive, unless tar stopped reading:
// its own error says why.
func errOrInvalid(err error) error {
	if errors.Is(err, io.ErrClosedPipe) {
		return err
	}
	return errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
}

// archivePath returns the path of an archive's entry relative to the
// archive's root, which it may not leave.
func archivePath(name string) (string, error) {
	clean := path.Clean(strings.TrimLeft(name, "/"))
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", errdefs.InvalidParameter(fmt.Errorf("invalid archive: %q is outside the destination", name))
	}
	return clean, nil
}

// CopyFromContainer returns a tar archive of a path of a running container,
// and the path's stat, as `docker cp` out of a container needs. It runs the
// container's own tar. The caller must close the archive, whose Read fails if
// the copy does.
func (a *KubernetesDockerAdapter) CopyFromContainer(ctx context.Context, nameOrID, src string) (io.ReadCloser, container.PathStat, error) {
	clean := path.Clean("/" + src)
	dir, base := path.Split(clean)
	operand := base
	switch {
	case clean == "/", src == ".", strings.HasSuffix(src, "/."):
		dir, base, operand = clean, ".", "."
	case strings.HasSuffix(src, "/"):
		// Follows a symlink to a directory, and fails on a file.
		operand += "/"
	}

	ctx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	go func() {
		_ = pw.CloseWithError(a.runTar(ctx, nameOrID, clean, []string{"-cf", "-", "-C", dir, "--", operand}, nil, pw))
	}()
	archive := &containerArchive{pipe: pr, cancel: cancel}

	// The first entry is the path itself: its header is the stat, and is
	// replayed to the caller.
	var head bytes.Buffer
	h, err := tar.NewReader(io.TeeReader(pr, &head)).Next()
	if err != nil {
		// tar may end an empty archive before it reports why it is empty.
		if _, copyErr := io.Copy(io.Discard, pr); copyErr != nil {
			err = copyErr
		}
		_ = archive.Close()
		if errdefs.IsConflict(err) {
			err = fmt.Errorf("%w: d2k copies files out of running containers only", err)
		}
		return nil, container.PathStat{}, err
	}
	archive.Reader = io.MultiReader(&head, pr)
	return archive, container.PathStat{
		Name: base, Size: h.Size, Mode: h.FileInfo().Mode(), Mtime: h.ModTime.UTC().Truncate(time.Second), LinkTarget: h.Linkname,
	}, nil
}

// containerArchive is an archive the container's tar is writing. Closing it
// stops the copy.
type containerArchive struct {
	io.Reader
	pipe   *io.PipeReader
	cancel context.CancelFunc
}

func (c *containerArchive) Close() error {
	c.cancel()
	return c.pipe.Close()
}

// runTar runs the container's tar and translates its failures: target is the
// path of the container they are about.
func (a *KubernetesDockerAdapter) runTar(ctx context.Context, nameOrID, target string, args []string, stdin io.Reader, stdout io.Writer) error {
	var stderr limitedBuffer
	code, err := a.ExecContainer(ctx, ExecOptions{Name: nameOrID, Cmd: append([]string{"tar"}, args...)}, ExecStreams{Stdin: stdin, Stdout: stdout, Stderr: &stderr})
	if err != nil && strings.Contains(err.Error(), "executable file not found") || code == 127 {
		return errdefs.NotImplemented(fmt.Errorf("container %s has no tar in its image: d2k needs it to copy files to or from a running container", nameOrID))
	}
	if err != nil {
		return err
	}
	if code == 0 {
		return nil
	}

	msg := strings.TrimSpace(stderr.buf.String())
	lower := strings.ToLower(msg)
	switch {
	case code == 1 && strings.Contains(lower, "file changed as we read it"):
		// GNU tar's archive is complete.
		return nil
	case strings.Contains(lower, "not a directory"):
		return errdefs.InvalidParameter(fmt.Errorf("%s: not a directory", target))
	case strings.Contains(lower, "no such file or directory"):
		return errdefs.NotFound(fmt.Errorf("could not find the file %s in container %s", target, nameOrID))
	case strings.Contains(lower, "permission denied"), strings.Contains(lower, "read-only file system"):
		return errdefs.Forbidden(fmt.Errorf("unable to copy %s: %s", target, msg))
	}
	return fmt.Errorf("unable to copy %s: tar exited with code %d: %s", target, code, msg)
}

// limitedBuffer keeps the first 4 KiB written to it.
type limitedBuffer struct{ buf bytes.Buffer }

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if room := 4096 - b.buf.Len(); room > 0 {
		_, _ = b.buf.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}
