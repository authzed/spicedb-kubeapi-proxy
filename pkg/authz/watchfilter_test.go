package authz

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/streaming"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/endpoints/request"
)

// watchFrames encodes an added event for each named ConfigMap the way the apiserver does.
func watchFrames(t *testing.T, contentType string, padding int, names ...string) [][]byte {
	t.Helper()

	info, ok := runtime.SerializerInfoForMediaType(codecs.SupportedMediaTypes(), contentType)
	require.True(t, ok)
	embedded := codecs.EncoderForVersion(info.Serializer, corev1.SchemeGroupVersion)
	streamEncoder := codecs.EncoderForVersion(info.StreamSerializer.Serializer, schema.GroupVersion{Version: "v1"})

	frames := make([][]byte, 0, len(names))
	for _, name := range names {
		object, err := runtime.Encode(embedded, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Data:       map[string]string{"padding": strings.Repeat("x", padding)},
		})
		require.NoError(t, err)

		var frame bytes.Buffer
		encoder := streaming.NewEncoder(info.StreamSerializer.NewFrameWriter(&frame), streamEncoder)
		require.NoError(t, encoder.Encode(&metav1.WatchEvent{
			Type:   string(watch.Added),
			Object: runtime.RawExtension{Raw: object},
		}))
		frames = append(frames, frame.Bytes())
	}
	return frames
}

func TestFilterWatchForwardsOnlyAllowedEvents(t *testing.T) {
	for _, contentType := range []string{runtime.ContentTypeJSON, runtime.ContentTypeProtobuf} {
		for name, padding := range map[string]int{"small": 0, "medium": 300, "larger than the decode buffer": 5000} {
			t.Run(contentType+"/"+name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				frames := watchFrames(t, contentType, padding, "denied-1", "allowed-1", "denied-2", "allowed-2", "denied-3")
				expected := append(bytes.Clone(frames[1]), frames[3]...)

				// All events are available in a single read, and the stream stays open.
				upstream, upstreamWriter := io.Pipe()
				go func() { _, _ = upstreamWriter.Write(bytes.Join(frames, nil)) }()

				filterer := &WatchResponseFilterer{
					watchResultTracker: &watchResultTracker{foundChanged: make(chan resultChange)},
				}
				resp := &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{contentType}},
					Body:       upstream,
					Request:    httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx),
				}
				require.NoError(t, filterer.filterWatch(resp, true))

				go func() {
					for _, name := range []string{"allowed-1", "allowed-2"} {
						select {
						case filterer.watchResultTracker.foundChanged <- resultChange{
							allowed:        true,
							namespacedName: types.NamespacedName{Namespace: "ns", Name: name},
						}:
						case <-ctx.Done():
							return
						}
					}
				}()

				got := make([]byte, len(expected))
				_, err := io.ReadFull(resp.Body, got)
				require.NoError(t, err)

				// Nothing else is forwarded once the stream ends.
				time.AfterFunc(100*time.Millisecond, cancel)
				rest, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Empty(t, string(rest))

				// The events may be forwarded in either order.
				require.Contains(t, []string{
					string(expected),
					string(frames[3]) + string(frames[1]),
				}, string(got))
			})
		}
	}
}

func TestWatchFilterRespReturnsUpstreamErrorsUnchanged(t *testing.T) {
	status := &metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonExpired, Code: http.StatusGone}
	for _, contentType := range []string{runtime.ContentTypeJSON, runtime.ContentTypeProtobuf} {
		t.Run(contentType, func(t *testing.T) {
			info, ok := runtime.SerializerInfoForMediaType(codecs.SupportedMediaTypes(), contentType)
			require.True(t, ok)
			serializer := info.Serializer
			if info.PrettySerializer != nil {
				serializer = info.PrettySerializer
			}
			body, err := runtime.Encode(codecs.EncoderForVersion(serializer, schema.GroupVersion{Version: "v1"}), status)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			ctx = request.WithRequestInfo(ctx, &request.RequestInfo{Verb: "watch", APIVersion: "v1", Resource: "configmaps"})

			mapper := meta.NewDefaultRESTMapper(nil)
			mapper.Add(corev1.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
			filterer := &WatchResponseFilterer{restMapper: mapper, watchResultTracker: &watchResultTracker{}}
			resp := &http.Response{
				StatusCode: http.StatusGone,
				Header:     http.Header{"Content-Type": []string{contentType}},
				Body:       io.NopCloser(bytes.NewReader(body)),
				Request:    httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx),
			}
			require.NoError(t, filterer.FilterResp(resp))

			got, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, string(body), string(got))
		})
	}
}
