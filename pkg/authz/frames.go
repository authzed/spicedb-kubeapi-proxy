package authz

import "io"

// frameCapturingReader wraps a frame reader and captures the frame being decoded, so
// that the original frame can be replayed against the client stream if the entry is
// authorized (instead of needing to re-encode the object).
//
// It must wrap the frame reader and not the response body: a frame reader may read past
// the end of a frame, and those bytes can belong to an entry that isn't authorized.
type frameCapturingReader struct {
	io.ReadCloser
	frame []byte
}

// Read reads the next frame, or the next part of it if p is too small to hold all of it.
func (f *frameCapturingReader) Read(p []byte) (int, error) {
	n, err := f.ReadCloser.Read(p)
	f.frame = append(f.frame, p[:n]...)
	return n, err
}

// takeFrame returns the bytes captured since the last call.
func (f *frameCapturingReader) takeFrame() []byte {
	frame := f.frame
	f.frame = nil
	return frame
}
